//! Tests of the supervisor against the stand-in and the test fills. Every
//! value is made up.

use std::collections::VecDeque;
use std::os::unix::fs::PermissionsExt as _;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::time::Duration;

use pplx_space_disk_record::{
    FailReason, LOCK_FILE, Layer, LocalFile, Phase, RECORD_FILE, Record, RecordDir, RecordError,
};
use tokio::sync::Notify;
use tokio::time::Instant;
use uuid::Uuid;

use super::{
    DeviceEnd, Found, LastFlush, OpenReport, RootSync, Step as Cut, StopMode, StopOutcome, Stopped,
    Supervisor, VolumeSpec,
};
use crate::Ended;
use crate::ForgetMode::{VolumeDeleted, VolumeKept};
use crate::Rested;
use crate::control::RestAnswer;
use crate::control::{BlockNumber, MgrPhase};
use crate::stand_in::{ABSENT, BOOT, How, Rig, Step, Syncs, device, lock, says};
use crate::{
    Config, Endpoint, Error, Host as _, HostState, MgrSpec, StartFailure, Unreadable, VolumeInfo,
};
use crate::{ReadError, SealedLayer, VolumeList, VolumeState, Why, after};

const MS: Duration = Duration::from_millis(1);
const SECOND: Duration = Duration::from_secs(1);
const NO_ANSWER: &str = "no answer within the limit";
const HOST_FAILS: &str = "the host could not say: a made-up failure";
const CLEAN: &str = "stop kill=false Some(Stopping) endpoint=false";
const KILL: &str = "stop kill=true Some(Stopping) endpoint=false";
const KILL_AT_START: &str = "stop kill=true Some(Starting) endpoint=false";

/// A change of one field, for a table of cases.
type Change<T> = fn(&mut T);

/// The record that the supervisor writes for `spec`.
fn written(spec: &VolumeSpec, device_id: u32, owner_tag: u64, phase: Phase) -> Option<Record> {
    Some(Record {
        boot_id: BOOT.to_owned(),
        volume_id: spec.id.to_string(),
        holder: spec.holder.clone(),
        bind_counter: spec.bind_counter,
        list_version: spec.list_version,
        node_counter: spec.node_counter,
        serve_counter: spec.serve_counter,
        layers: spec.layers.clone(),
        write: spec.write.clone(),
        device_id,
        owner_tag,
        phase,
        at_rest: false,
        flushed_at_stop: false,
        file_system_made: true,
        writes_in_doubt: false,
        rest_asked: false,
        recoveries: Vec::new(),
        deleted: false,
        coming_write: None,
        held_seal: None,
    })
}

/// The record that a failed start leaves when it could end everything.
fn rested(spec: &VolumeSpec, device_id: u32, owner_tag: u64) -> Option<Record> {
    let mut record = written(spec, device_id, owner_tag, Phase::Stopping);
    if let Some(record) = &mut record {
        record.at_rest = true;
    }
    record
}

/// Writes a record of `spec` with tag 55, as a supervisor of before left it.
fn put(rig: &Rig, spec: &VolumeSpec, boot: &str, device_id: u32, phase: Phase) {
    let mut record = written(spec, device_id, 55, phase).unwrap();
    boot.clone_into(&mut record.boot_id);
    let dir = RecordDir::open(&rig.config.directory_of(spec.id)).unwrap();
    dir.create(&record).unwrap();
}

/// A program of the volume runs at the host and has no socket.
async fn phantom(rig: &Rig, volume: Uuid) {
    *lock(&rig.host.how) = How::Phantom;
    let spec = MgrSpec {
        volume,
        directory: rig.config.directory_of(volume),
        socket: rig.config.socket_of(volume),
        device_id: 0,
        owner_tag: 0,
        boot_id: BOOT.to_owned(),
    };
    rig.host.start(&spec).await.unwrap();
    rig.calls();
}

/// Starts a supervisor whose host cannot say whether a program runs, so that
/// a tree of another boot stays.
async fn start_and_keep(rig: &Rig, supervisor: &Supervisor) {
    rig.host.fail_state.store(true, SeqCst);
    supervisor.start().await.unwrap();
    rig.host.fail_state.store(false, SeqCst);
    rig.calls();
}

/// The bytes of a volume's record file.
fn bytes(rig: &Rig, volume: Uuid) -> Vec<u8> {
    std::fs::read(rig.config.directory_of(volume).join(RECORD_FILE)).unwrap()
}

/// Every name under the rig's directory, with the bytes of each file.
fn tree(rig: &Rig) -> Vec<(PathBuf, Vec<u8>)> {
    let (mut found, mut open) = (Vec::new(), vec![rig.temp.path().to_owned()]);
    while let Some(directory) = open.pop() {
        for entry in std::fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            found.push((path.clone(), std::fs::read(&path).unwrap_or_default()));
            if path.is_dir() {
                open.push(path);
            }
        }
    }
    found.sort();
    found
}

fn phase_of(rig: &Rig, volume: Uuid) -> Option<Phase> {
    rig.record(volume).map(|record| record.phase)
}

fn block(major: u32, minor: u32) -> Option<BlockNumber> {
    Some(BlockNumber { major, minor })
}

fn not_ours(device_id: u32, owner_tag: u64) -> StartFailure {
    StartFailure::NotOurs {
        device_id,
        owner_tag,
    }
}

fn no_answer(last: &str) -> StartFailure {
    let last = last.to_owned();
    StartFailure::NoAnswer { last }
}

/// The cause of a failed start, and whether the program was left running.
async fn failed(supervisor: &Supervisor, spec: VolumeSpec) -> Option<(StartFailure, bool)> {
    match supervisor.serve(spec).await {
        Err(Error::StartFailed {
            cause,
            left_running,
            ..
        }) => Some((cause, left_running)),
        _ => None,
    }
}

fn refused<T>(result: Result<T, Error>) -> Option<(Phase, Why)> {
    match result {
        Err(Error::Refused { phase, why, .. }) => Some((phase, why)),
        _ => None,
    }
}

#[tokio::test]
async fn the_first_serve_writes_the_record_before_the_start_and_a_repeat_starts_nothing() {
    let rig = Rig::new();
    let (supervisor, report) = rig.start().await;
    let (volumes, stale, unreadable) = (Vec::new(), Vec::new(), Vec::new());
    let nothing = OpenReport {
        volumes,
        stale,
        unreadable,
    };
    assert_eq!(report, nothing);
    let spec = rig.spec(1);
    assert_eq!(supervisor.endpoint(spec.id), None);
    assert_eq!(supervisor.serve(spec.clone()).await.unwrap(), device(7));
    assert_eq!(supervisor.endpoint(spec.id), Some(device(7)));
    // The host read the record in its start: it was there, in phase starting.
    let mut calls = rig.calls();
    calls.dedup();
    let start = "start 7 100 Some(Starting)";
    // The two namings, before and after the open, are next to each other.
    assert_eq!(calls, [start, "health", "number", "health"]);
    let name = "00000000-0000-0000-0000-000000000001";
    let started = MgrSpec {
        volume: spec.id,
        directory: rig.config.volumes_root.join(name),
        socket: rig.config.run_root.join(format!("{name}.sock")),
        device_id: 7,
        owner_tag: 100,
        boot_id: BOOT.to_owned(),
    };
    assert_eq!(lock(&rig.host.last).clone(), Some(started));
    assert_eq!(rig.record(spec.id), written(&spec, 7, 100, Phase::Serving));
    assert_eq!(supervisor.serve(spec.clone()).await.unwrap(), device(7));
    assert_eq!(rig.calls(), ["state", "health", "number"]);
    assert_eq!(supervisor.endpoint(spec.id), Some(device(7)));
    assert_eq!(rig.record(spec.id), written(&spec, 7, 100, Phase::Serving));
}

#[tokio::test]
async fn serve_makes_the_directory_and_a_program_that_failed_is_killed() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    std::fs::remove_dir(&rig.config.volumes_root).unwrap();
    let unmade = supervisor.serve(Rig::bare(2)).await;
    assert!(matches!(unmade, Err(Error::Directory { .. })));
    std::fs::create_dir(&rig.config.volumes_root).unwrap();
    // No directory and no write data file: the stand-in says that it failed.
    let spec = Rig::bare(1);
    let error = supervisor.serve(spec.clone()).await.unwrap_err();
    let text = format!(
        "volume {}: the start failed: the program failed: {ABSENT}; the record is at rest, \
         so the next serve needs a new write file",
        spec.id
    );
    assert_eq!(error.to_string(), text);
    let made = std::fs::metadata(rig.config.directory_of(spec.id)).unwrap();
    // A parent directory may hand down its set-group-id bit; every other bit is checked.
    assert_eq!(made.permissions().mode() & 0o5777, 0o700);
    let calls = rig.calls();
    assert_eq!(calls[calls.len() - 2..], [KILL_AT_START, "end 7 101"]);
    assert_eq!(rig.record(spec.id), rested(&spec, 7, 101));
    assert_eq!(supervisor.endpoint(spec.id), None);
}

#[tokio::test]
async fn a_symlink_at_the_name_of_a_volume_is_refused_and_its_target_is_untouched() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = Rig::bare(1);
    let target = rig.temp.path().join("target");
    std::fs::create_dir(&target).unwrap();
    std::os::unix::fs::symlink(&target, rig.config.directory_of(spec.id)).unwrap();
    let served = supervisor.serve(spec).await;
    assert!(matches!(
        served,
        Err(Error::Record {
            source: RecordError::NotADirectory,
            ..
        })
    ));
    assert_eq!(std::fs::read_dir(&target).unwrap().count(), 0);
    assert!(rig.calls().is_empty());
}

#[tokio::test]
async fn a_device_id_is_the_lowest_free_one_and_is_held_until_the_record_is_forgotten() {
    let rig = Rig::new();
    put(&rig, &rig.spec(5), BOOT, 8, Phase::Stopping);
    let (supervisor, _) = rig.start().await;
    assert_eq!(supervisor.serve(rig.spec(1)).await.unwrap(), device(7));
    assert_eq!(supervisor.serve(rig.spec(2)).await.unwrap(), device(9));
    let spec = rig.spec(3);
    let served = supervisor.serve(spec.clone()).await;
    assert!(matches!(served, Err(Error::NoDeviceId { volume }) if volume == spec.id));
    assert_eq!(rig.record(spec.id), None);
    // A stop keeps the device ID. Forgetting the record frees it.
    let first = Uuid::from_u128(1);
    let _ = supervisor
        .stop(first, StopMode::Clean)
        .await
        .unwrap()
        .seen();
    assert!(matches!(
        supervisor.serve(spec.clone()).await,
        Err(Error::NoDeviceId { .. })
    ));
    supervisor.forget(first, rig.kept(first)).await.unwrap();
    assert_eq!(supervisor.serve(spec.clone()).await.unwrap(), device(7));
    // A tag is taken from the source for each serve of a new volume, also
    // for the two that found no free ID.
    assert_eq!(rig.record(spec.id), written(&spec, 7, 104, Phase::Serving));
}

#[tokio::test]
async fn each_failed_start_kills_the_program_and_moves_the_record_to_stopping() {
    let no_socket = std::io::Error::from_raw_os_error(2);
    let no_socket = format!("the socket could not be reached: {no_socket}");
    let text = |text: &str| text.to_owned();
    // How the program is, whether the device fails, whether the kill fails.
    let cases = [
        (How::Never, false, false, no_answer(&no_socket)),
        (How::Hang, false, false, no_answer(NO_ANSWER)),
        (How::WrongTag, false, false, not_ours(7, 101)),
        (How::WrongDevice, false, false, not_ours(8, 100)),
        (
            How::FailStart,
            false,
            false,
            StartFailure::Host(text("a made-up failure of the start")),
        ),
        (
            How::Good,
            true,
            false,
            StartFailure::Devices(text("a made-up failure of the device")),
        ),
        (How::WrongTag, false, true, not_ours(7, 101)),
    ];
    for (how, no_device, no_kill, cause) in cases {
        let mut rig = Rig::new();
        rig.config.start_limit = 300 * MS;
        let (supervisor, _) = rig.start().await;
        let spec = rig.spec(1);
        *lock(&rig.host.how) = how;
        rig.devices.fail.store(no_device, SeqCst);
        rig.host.fail_kill.store(no_kill, SeqCst);
        assert_eq!(
            failed(&supervisor, spec.clone()).await,
            Some((cause, no_kill)),
            "{how:?}"
        );
        // The device is ended and the record put at rest only when the
        // program was killed.
        let calls = rig.calls();
        let ends = calls.iter().skip_while(|call| *call != KILL_AT_START);
        let want: &[&str] = if no_kill {
            &[KILL_AT_START]
        } else {
            &[KILL_AT_START, "end 7 100"]
        };
        assert_eq!(ends.collect::<Vec<_>>(), want);
        let record = if no_kill {
            written(&spec, 7, 100, Phase::Stopping)
        } else {
            rested(&spec, 7, 100)
        };
        assert_eq!(rig.record(spec.id), record);
        let data = rig.config.directory_of(spec.id).join("write.data");
        assert_eq!(std::fs::read(data).unwrap(), b"made-up bytes");
        assert_eq!(supervisor.endpoint(spec.id), None);
    }
}

#[tokio::test]
async fn a_program_that_comes_late_is_served() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    *lock(&rig.host.how) = How::Late(30 * MS);
    assert_eq!(supervisor.serve(rig.spec(1)).await.unwrap(), device(7));
    // It was asked before its socket was there, and while it started.
    let calls = rig.calls();
    assert!(
        calls.iter().filter(|call| *call == "health").count() >= 3,
        "{calls:?}"
    );
}

#[tokio::test]
async fn a_program_that_sees_another_block_device_fails_the_start() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let other = |health, devices| Some((StartFailure::DeviceNumber { health, devices }, false));
    *lock(&rig.host.block) = block(250, 8);
    let cause = failed(&supervisor, rig.spec(1)).await;
    assert_eq!(cause, other((250, 8), (250, 7)));
    // The next volume gets device 8, and the same numbers now fit.
    assert_eq!(supervisor.serve(rig.spec(2)).await.unwrap(), device(8));
    *lock(&rig.host.block) = block(251, 9);
    let cause = failed(&supervisor, rig.spec(3)).await;
    assert_eq!(cause, other((251, 9), (250, 9)));
}

#[tokio::test]
async fn a_serve_of_a_record_that_starts_goes_on_with_its_device_id_and_tag() {
    let rig = Rig::new();
    let spec = rig.spec(1);
    put(&rig, &spec, BOOT, 9, Phase::Starting);
    let (supervisor, _) = rig.start().await;
    rig.calls();
    assert_eq!(supervisor.serve(spec.clone()).await.unwrap(), device(9));
    let start = "start 9 100 Some(Starting)";
    assert_eq!(rig.calls()[..3], ["state", "end 9 55", start]);
    assert_eq!(rig.record(spec.id), written(&spec, 9, 100, Phase::Serving));
    // Two serves of one volume at once run one after the other.
    let spec = rig.spec(2);
    let (one, other) = tokio::join!(supervisor.serve(spec.clone()), supervisor.serve(spec));
    assert_eq!((one.unwrap(), other.unwrap()), (device(7), device(7)));
    let starts = rig
        .calls()
        .into_iter()
        .filter(|call| call.starts_with("start"));
    assert_eq!(starts.count(), 1);
}

#[tokio::test]
async fn a_serve_that_does_not_fit_the_record_is_refused_with_the_phase() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let mut spec = rig.spec(1);
    spec.bind_counter = 2;
    supervisor.serve(spec.clone()).await.unwrap();
    rig.calls();
    let changes: [(Change<VolumeSpec>, Why); 8] = [
        (|spec| spec.bind_counter = 3, Why::OtherBind),
        // An old holder that calls late is not told that its serve is on.
        (|spec| spec.bind_counter = 1, Why::OtherBind),
        (|spec| spec.holder.push('b'), Why::OtherSpec),
        (|spec| spec.list_version = 2, Why::OtherSpec),
        (|spec| spec.node_counter = 2, Why::OtherSpec),
        (|spec| spec.serve_counter = 2, Why::OtherSpec),
        (
            |spec| spec.layers.push(layer(77, Some("made-up-key"))),
            Why::OtherSpec,
        ),
        (|spec| spec.write.index.push('x'), Why::OtherSpec),
    ];
    for (change, why) in changes {
        let mut other = spec.clone();
        change(&mut other);
        let bind = other.bind_counter;
        let served = supervisor.serve(other).await;
        let want = Some((Phase::Serving, why));
        assert_eq!(refused(served), want, "bind counter {bind}");
    }
    assert!(rig.calls().is_empty());
    assert_eq!(supervisor.endpoint(spec.id), Some(device(7)));
    // The program is gone: the record still says serving.
    rig.host.die(spec.id);
    let served = supervisor.serve(spec.clone()).await;
    assert_eq!(refused(served), Some((Phase::Serving, Why::NotLive)));
    assert_eq!(rig.calls(), ["state"]);
    assert_eq!(supervisor.endpoint(spec.id), None);
    // A second serve of the volume after a stop is refused.
    let _ = supervisor
        .stop(spec.id, StopMode::Forced)
        .await
        .unwrap()
        .seen();
    let served = supervisor.serve(spec.clone()).await;
    assert_eq!(refused(served), Some((Phase::Stopping, Why::Ended)));
    let ended = Phase::Failed(FailReason::TriesUsedUp);
    let spec = rig.spec(2);
    put(&rig, &spec, BOOT, 8, ended);
    let served = supervisor.serve(spec).await;
    assert_eq!(refused(served), Some((ended, Why::Ended)));
}

/// A layer with a key, or with a local file only.
fn layer(number: u128, key: Option<&str>) -> Layer {
    let (file, digest) = ("layer.data".to_owned(), None);
    Layer {
        id: Uuid::from_u128(number),
        size: 1,
        key: key.map(str::to_owned),
        stored: false,
        object: None,
        local: key.is_none().then_some(LocalFile { file, digest }),
    }
}

#[tokio::test]
async fn local_layers_leaves_out_a_layer_with_no_file_on_this_host() {
    let rig = Rig::new();
    let mut spec = rig.spec(1);
    spec.layers = vec![layer(1, Some("made-up key")), layer(2, None)];
    spec.write.parent = Some(Uuid::from_u128(2));
    put(&rig, &spec, BOOT, 7, Phase::Stopping);
    let (supervisor, _) = rig.opened().await;
    supervisor.start().await.unwrap();
    let local = supervisor.local_layers(spec.id).await.unwrap();
    assert_eq!(local, [layer(2, None)]);
}

#[tokio::test]
async fn a_record_of_another_boot_is_listed_and_no_verb_touches_it() {
    let rig = Rig::new();
    let spec = rig.spec(1);
    put(&rig, &spec, "boot-b", 7, Phase::Serving);
    let before = bytes(&rig, spec.id);
    let (supervisor, report) = rig.opened().await;
    start_and_keep(&rig, &supervisor).await;
    assert_eq!(report.stale, [spec.id.to_string()]);
    assert!(report.volumes.is_empty() && report.unreadable.is_empty());
    let other_boot = |error| matches!(error, Error::OtherBoot { volume } if volume == spec.id);
    let served = supervisor.serve(spec.clone()).await.unwrap_err();
    let stopped = supervisor
        .stop(spec.id, StopMode::Forced)
        .await
        .unwrap_err();
    assert!(other_boot(served) && other_boot(stopped));
    assert!(other_boot(
        supervisor.forget(spec.id, VolumeKept).await.unwrap_err()
    ));
    assert_eq!(bytes(&rig, spec.id), before);
    assert!(rig.calls().is_empty());
    // Its device ID is not held: nothing of the record was read.
    assert_eq!(supervisor.serve(rig.spec(2)).await.unwrap(), device(7));
}

/// What happens to a serving volume before the supervisor starts again.
#[derive(Debug, Clone, Copy)]
enum Then {
    Nothing,
    Dies,
    OtherTag,
    SaysFailed,
    NoAnswer,
    NoDevice,
    OtherBlock,
    SameBlock,
    HostMute,
    HostFails,
}

#[tokio::test]
async fn the_start_adopts_a_serving_volume_or_reports_it_lost_and_only_reads() {
    let named = "state health number";
    let all = "state health number number health";
    // What happens, why the volume is lost if it is, and the calls.
    let rows = [
        (Then::Nothing, None, all),
        (Then::Dies, Some("the program is gone"), "state"),
        (
            Then::OtherTag,
            Some("the program answers for device 7 with tag 101"),
            "state health",
        ),
        (
            Then::SaysFailed,
            Some("the program is in phase Failed(\"made-up\")"),
            "state health",
        ),
        (Then::NoAnswer, Some(NO_ANSWER), "state health"),
        (
            Then::NoDevice,
            Some("the block device could not be named: a made-up failure of the device"),
            named,
        ),
        (
            Then::OtherBlock,
            Some("the program sees block device (250, 9), the caller (250, 7)"),
            named,
        ),
        (Then::SameBlock, None, all),
        (Then::HostMute, Some(NO_ANSWER), "state"),
        (Then::HostFails, Some(HOST_FAILS), "state"),
    ];
    for (then, lost, calls) in rows {
        let mut rig = Rig::new();
        let (first, _) = rig.start().await;
        let spec = rig.spec(1);
        first.serve(spec.clone()).await.unwrap();
        let stand_in = rig.host.stand_in(spec.id);
        match then {
            Then::Nothing => {}
            Then::Dies => rig.host.die(spec.id),
            Then::OtherTag => lock(&stand_in.health).owner_tag = 101,
            Then::SaysFailed => lock(&stand_in.health).phase = MgrPhase::Failed("made-up".into()),
            Then::NoAnswer => *lock(&rig.control.script) = Some(VecDeque::new()),
            Then::NoDevice => rig.devices.fail.store(true, SeqCst),
            Then::OtherBlock => lock(&stand_in.health).block = block(250, 9),
            Then::SameBlock => lock(&stand_in.health).block = block(250, 7),
            Then::HostMute => rig.host.mute.store(true, SeqCst),
            Then::HostFails => rig.host.fail_state.store(true, SeqCst),
        }
        // Only the start that gets no answer waits the limit out.
        if matches!(then, Then::NoAnswer) {
            rig.config.control_limit = 200 * MS;
        }
        let before = bytes(&rig, spec.id);
        rig.calls();
        let (second, report) = rig.start().await;
        let adopted = lost.is_none().then(|| device(7));
        let found = lost.map_or(Found::Adopted(device(7)), |why| Found::Lost(why.to_owned()));
        assert_eq!(report.volumes, [(spec.id, found)], "{then:?}");
        assert_eq!(rig.calls().join(" "), calls, "{then:?}");
        assert_eq!(second.endpoint(spec.id), adopted, "{then:?}");
        assert_eq!(bytes(&rig, spec.id), before);
    }
}

#[tokio::test]
async fn the_start_reports_a_volume_that_starts_stops_or_failed_and_writes_nothing() {
    let ended = Phase::Failed(FailReason::NotOurs);
    // Whether a program runs, and whether the host does not say.
    for (runs, mute) in [(false, false), (true, false), (false, true)] {
        let running = runs || mute;
        let rows = [
            (Phase::Starting, Found::Starting { running }),
            (Phase::Stopping, Found::Stopping { running }),
            (ended, Found::Failed { running }),
        ];
        for (phase, found) in rows {
            let mut rig = Rig::new();
            // Only a host that says nothing is waited out, and then no
            // program is asked.
            if mute {
                rig.config.control_limit = 100 * MS;
            }
            let spec = rig.spec(1);
            put(&rig, &spec, BOOT, 8, phase);
            if runs {
                phantom(&rig, spec.id).await;
            }
            rig.host.mute.store(mute, SeqCst);
            let before = bytes(&rig, spec.id);
            let (supervisor, report) = rig.start().await;
            assert_eq!(report.volumes, [(spec.id, found)]);
            // A running program of a volume that did not fail is asked
            // for its word on its flushes.
            let asked = runs && phase != ended;
            let calls: &[&str] = if asked {
                &["state", "health"]
            } else {
                &["state"]
            };
            assert_eq!(rig.calls(), calls);
            assert_eq!(supervisor.endpoint(spec.id), None);
            assert_eq!(bytes(&rig, spec.id), before);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn the_start_ends_within_one_control_limit_when_no_program_answers() {
    let rig = Rig::new();
    for (number, device_id, phase) in [(1, 7, Phase::Serving), (2, 8, Phase::Stopping)] {
        let spec = rig.spec(number);
        put(&rig, &spec, BOOT, device_id, phase);
        phantom(&rig, spec.id).await;
    }
    *lock(&rig.control.script) = Some(VecDeque::new());
    let begin = Instant::now();
    let (_, report) = rig.start().await;
    assert_eq!(begin.elapsed(), rig.config.control_limit);
    let found: Vec<Found> = report.volumes.into_iter().map(|(_, found)| found).collect();
    let running = true;
    assert_eq!(
        found,
        [
            Found::Lost(NO_ANSWER.to_owned()),
            Found::Stopping { running }
        ]
    );
    let mut calls = rig.calls();
    calls.sort();
    assert_eq!(calls, ["health", "health", "state", "state"]);
}

#[tokio::test(start_paused = true)]
async fn a_program_that_never_answers_fails_the_start_at_the_start_limit() {
    let mut rig = Rig::new();
    rig.config.health_pause = 100 * MS;
    let (supervisor, _) = rig.start().await;
    *lock(&rig.host.how) = How::Phantom;
    *lock(&rig.control.script) = Some(VecDeque::new());
    let begin = Instant::now();
    let cause = no_answer(NO_ANSWER);
    assert_eq!(failed(&supervisor, rig.spec(1)).await, Some((cause, false)));
    assert_eq!(begin.elapsed(), 30 * SECOND);
    // A call gets the control limit, or what is left of the start limit.
    let calls = [(0, 10_000), (10_100, 10_000), (20_200, 9_800)];
    assert_eq!(
        *lock(&rig.control.calls),
        calls.map(|(at, limit)| (at * MS, limit * MS))
    );
}

#[tokio::test(start_paused = true)]
async fn a_health_call_with_no_answer_after_the_open_is_made_again() {
    let mut rig = Rig::new();
    rig.config.health_pause = 100 * MS;
    let (supervisor, _) = rig.start().await;
    *lock(&rig.host.how) = How::Phantom;
    let serving = || says(MgrPhase::Serving, 7, 100);
    // The second call is the one after the open.
    let script = [serving(), Step::Fails, serving()];
    *lock(&rig.control.script) = Some(script.into());
    assert_eq!(supervisor.serve(rig.spec(1)).await.unwrap(), device(7));
    assert_eq!(
        *lock(&rig.control.calls),
        [0, 0, 100].map(|at| (at * MS, 10 * SECOND))
    );
    // A wrong answer there is not asked again.
    let script = [
        says(MgrPhase::Serving, 8, 101),
        says(MgrPhase::Serving, 8, 100),
    ];
    *lock(&rig.control.script) = Some(script.into());
    let cause = not_ours(8, 100);
    assert_eq!(failed(&supervisor, rig.spec(2)).await, Some((cause, false)));
    assert_eq!(lock(&rig.control.calls).len(), 5);
}

#[tokio::test(start_paused = true)]
async fn a_program_that_is_silent_after_the_open_fails_the_start_at_the_start_limit() {
    let mut rig = Rig::new();
    rig.config.health_pause = 100 * MS;
    let (supervisor, _) = rig.start().await;
    *lock(&rig.host.how) = How::Phantom;
    let script = [says(MgrPhase::Serving, 7, 100)];
    *lock(&rig.control.script) = Some(script.into());
    let begin = Instant::now();
    let cause = no_answer(NO_ANSWER);
    assert_eq!(failed(&supervisor, rig.spec(1)).await, Some((cause, false)));
    assert_eq!(begin.elapsed(), 30 * SECOND);
}

#[tokio::test(start_paused = true)]
async fn health_calls_are_a_pause_apart_and_a_device_that_is_not_named_fails_the_start() {
    let mut rig = Rig::new();
    rig.config.health_pause = 100 * MS;
    let (supervisor, _) = rig.start().await;
    *lock(&rig.host.how) = How::Phantom;
    let script = [
        Step::Fails,
        says(MgrPhase::Starting, 7, 100),
        says(MgrPhase::Serving, 7, 100),
        // After the open.
        says(MgrPhase::Serving, 7, 100),
    ];
    *lock(&rig.control.script) = Some(script.into());
    assert_eq!(supervisor.serve(rig.spec(1)).await.unwrap(), device(7));
    assert_eq!(
        *lock(&rig.control.calls),
        [0, 100, 200, 200].map(|at| (at * MS, 10 * SECOND))
    );
    // A program that says that it stops ends the start at once.
    *lock(&rig.control.script) = Some([says(MgrPhase::Stopping, 8, 101)].into());
    let cause = StartFailure::MgrStopping;
    assert_eq!(failed(&supervisor, rig.spec(2)).await, Some((cause, false)));
    *lock(&rig.control.script) = Some([says(MgrPhase::Serving, 9, 102)].into());
    rig.devices.hang.store(true, SeqCst);
    let begin = Instant::now();
    let cause = StartFailure::Devices(NO_ANSWER.to_owned());
    assert_eq!(failed(&supervisor, rig.spec(3)).await, Some((cause, false)));
    assert_eq!(begin.elapsed(), 30 * SECOND);
}

#[tokio::test(start_paused = true)]
async fn a_clean_stop_that_hangs_is_killed_at_the_stop_limit_also_with_no_caller() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    *lock(&rig.host.how) = How::Phantom;
    let serving = || says(MgrPhase::Serving, 7, 100);
    *lock(&rig.control.script) = Some([serving(), serving()].into());
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    rig.calls();
    rig.host.stuck.store(true, SeqCst);
    let begin = Instant::now();
    let stopped = supervisor
        .stop(spec.id, StopMode::Clean)
        .await
        .unwrap()
        .seen();
    assert_eq!((stopped.clean_answered, stopped.killed), (false, true));
    // One second for the program's word on its flushes, then the stop limit.
    assert_eq!(begin.elapsed(), 31 * SECOND);
    let calls = ["health", "stop", CLEAN, KILL, "state", "end 7 100"];
    assert_eq!(rig.calls(), calls);
    // The request to end got the control limit.
    assert_eq!(
        lock(&rig.control.calls).last().map(|call| call.1),
        Some(10 * SECOND)
    );
    // A stop whose caller goes away in the host's stuck stop kills too.
    let serving = || says(MgrPhase::Serving, 8, 101);
    *lock(&rig.control.script) = Some([serving(), serving()].into());
    let spec = rig.spec(2);
    supervisor.serve(spec.clone()).await.unwrap();
    rig.calls();
    let caller = tokio::spawn(async move { supervisor.stop(spec.id, StopMode::Clean).await });
    tokio::time::sleep(20 * SECOND).await;
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    assert_eq!(rig.calls(), ["health", "stop", CLEAN]);
    tokio::time::sleep(20 * SECOND).await;
    assert_eq!(rig.calls(), [KILL, "state", "end 8 101"]);
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Stopping));
}

#[tokio::test]
async fn a_stop_moves_the_record_first_and_ends_the_program() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    let missing = supervisor.stop(spec.id, StopMode::Clean).await;
    assert!(matches!(missing, Err(Error::NoRecord { volume }) if volume == spec.id));
    supervisor.serve(spec.clone()).await.unwrap();
    rig.calls();
    // The host saw the record in phase stopping and no endpoint.
    let stopped = |clean_answered, killed, flush| Stopped {
        clean_answered,
        killed,
        device: DeviceEnd::Ended,
        flush,
    };
    let clean = supervisor
        .stop(spec.id, StopMode::Clean)
        .await
        .unwrap()
        .seen();
    assert_eq!(clean, stopped(true, false, LastFlush::NoneFailed));
    assert_eq!(rig.calls(), ["health", "stop", CLEAN, "state", "end 7 100"]);
    let mut marked = written(&spec, 7, 100, Phase::Stopping).unwrap();
    marked.flushed_at_stop = true;
    assert_eq!(rig.record(spec.id), Some(marked.clone()));
    assert_eq!(supervisor.endpoint(spec.id), None);
    // A repeat is safe. Nothing answers the request now, and the stop ends.
    // It answers the flush from the record.
    let clean = supervisor
        .stop(spec.id, StopMode::Clean)
        .await
        .unwrap()
        .seen();
    let forced = supervisor
        .stop(spec.id, StopMode::Forced)
        .await
        .unwrap()
        .seen();
    assert_eq!(
        (clean, forced),
        (
            stopped(false, false, LastFlush::NoneFailed),
            stopped(false, true, LastFlush::NoneFailed)
        )
    );
    assert_eq!(rig.record(spec.id), Some(marked));
    let again = [
        "health",
        "stop",
        CLEAN,
        "state",
        "end 7 100",
        "health",
        KILL,
        "state",
        "end 7 100",
    ];
    assert_eq!(rig.calls(), again);
    // A forced stop asks the program for its word and for nothing else. The
    // program is killed, so that word is of no last flush.
    let spec = rig.spec(2);
    supervisor.serve(spec.clone()).await.unwrap();
    rig.calls();
    let forced = supervisor
        .stop(spec.id, StopMode::Forced)
        .await
        .unwrap()
        .seen();
    assert_eq!(forced, stopped(false, true, LastFlush::NotKnown));
    assert_eq!(rig.calls(), ["health", KILL, "state", "end 8 101"]);
    assert_eq!(rig.record(spec.id), written(&spec, 8, 101, Phase::Stopping));
    let data = rig.config.directory_of(spec.id).join("write.data");
    assert_eq!(std::fs::read(data).unwrap(), b"made-up bytes");
}

#[tokio::test]
async fn a_stop_whose_kill_fails_or_leaves_the_program_is_an_error() {
    let mut rig = Rig::new();
    rig.config.control_limit = 2 * SECOND;
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    rig.host.unkillable.store(true, SeqCst);
    let stopped = supervisor.stop(spec.id, StopMode::Forced).await;
    assert!(matches!(stopped, Err(Error::StillRunning { volume }) if volume == spec.id));
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Stopping));
    // The record stays while the program runs.
    let forgotten = supervisor.forget(spec.id, rig.kept(spec.id)).await;
    assert!(matches!(forgotten, Err(Error::StillRunning { volume }) if volume == spec.id));
    rig.host.fail_kill.store(true, SeqCst);
    let host_error = |result: Result<(), Error>| match result {
        Err(Error::Host { source, .. }) => source.to_string(),
        _ => String::new(),
    };
    let stopped = supervisor.stop(spec.id, StopMode::Forced).await;
    assert_eq!(
        host_error(stopped.map(drop)),
        "a made-up failure of the kill"
    );
    // A host that does not say whether the program runs is an error.
    rig.host.mute.store(true, SeqCst);
    assert_eq!(
        host_error(
            supervisor
                .forget(spec.id, rig.kept(spec.id))
                .await
                .map(drop)
        ),
        NO_ANSWER
    );
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Stopping));
    // A failed record stays failed, and its program is killed.
    let ended = Phase::Failed(FailReason::NotOurs);
    let spec = rig.spec(2);
    put(&rig, &spec, BOOT, 8, ended);
    phantom(&rig, spec.id).await;
    rig.host.fail_kill.store(false, SeqCst);
    rig.host.mute.store(false, SeqCst);
    rig.host.unkillable.store(false, SeqCst);
    let _ = supervisor
        .stop(spec.id, StopMode::Forced)
        .await
        .unwrap()
        .seen();
    assert_eq!(
        rig.calls(),
        [
            "stop kill=true Some(Failed(NotOurs)) endpoint=false",
            "state",
            "end 8 55"
        ]
    );
    assert_eq!(phase_of(&rig, spec.id), Some(ended));
}

#[tokio::test]
async fn forget_is_refused_while_the_record_starts_or_serves_and_removes_only_the_record() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    supervisor
        .forget(Uuid::from_u128(9), VolumeKept)
        .await
        .unwrap();
    let starting = rig.spec(1);
    put(&rig, &starting, BOOT, 9, Phase::Starting);
    let serving = rig.spec(2);
    supervisor.serve(serving.clone()).await.unwrap();
    // The program of the serving record is gone, and the record stays.
    rig.host.die(serving.id);
    rig.calls();
    for (spec, phase) in [(&starting, Phase::Starting), (&serving, Phase::Serving)] {
        let before = bytes(&rig, spec.id);
        let forgotten = supervisor.forget(spec.id, rig.kept(spec.id)).await;
        assert_eq!(refused(forgotten), Some((phase, Why::NotStopped)));
        assert_eq!(bytes(&rig, spec.id), before);
    }
    assert!(rig.calls().is_empty());
    // From stopping and from failed, with the program gone, the record goes.
    let ended = rig.spec(3);
    let used_up = Phase::Failed(FailReason::TriesUsedUp);
    put(&rig, &ended, BOOT, 8, used_up);
    let _ = supervisor
        .stop(serving.id, StopMode::Forced)
        .await
        .unwrap()
        .seen();
    // A failed record goes only with a deleted volume.
    supervisor.forget(ended.id, VolumeDeleted).await.unwrap();
    assert_eq!(rig.record(ended.id), None);
    for spec in [&serving] {
        supervisor.forget(spec.id, rig.kept(spec.id)).await.unwrap();
        let entries = std::fs::read_dir(rig.config.directory_of(spec.id)).unwrap();
        let mut names: Vec<_> = entries.map(|entry| entry.unwrap().file_name()).collect();
        names.sort();
        assert_eq!(names, [LOCK_FILE]);
        assert_eq!(supervisor.endpoint(spec.id), None);
        supervisor.forget(spec.id, rig.kept(spec.id)).await.unwrap();
    }
}

#[tokio::test]
async fn the_volumes_are_read_from_the_records_and_what_is_no_volume_is_listed() {
    let rig = Rig::new();
    let root = &rig.config.volumes_root;
    std::fs::create_dir(root.join("not-a-volume")).unwrap();
    std::fs::create_dir(root.join("00000000-0000-0000-0000-00000000000A")).unwrap();
    std::fs::create_dir(root.join("00000000-0000-0000-0000-00000000000b")).unwrap();
    let cut = rig.spec(4);
    std::fs::write(rig.config.directory_of(cut.id).join(RECORD_FILE), b"").unwrap();
    let moved = rig.spec(5);
    put(&rig, &moved, BOOT, 9, Phase::Serving);
    let sixth = rig.config.directory_of(Uuid::from_u128(6));
    std::fs::rename(rig.config.directory_of(moved.id), sixth).unwrap();
    put(&rig, &rig.spec(3), "boot-b", 7, Phase::Serving);
    let mut local = rig.spec(2);
    local.holder = "holder-b".to_owned();
    local.layers.push(layer(77, None));
    local.write.parent = Some(Uuid::from_u128(77));
    put(&rig, &local, BOOT, 8, Phase::Stopping);
    let (supervisor, report) = rig.opened().await;
    start_and_keep(&rig, &supervisor).await;
    let unreadable = |name: &str, why: &str| Unreadable {
        name: format!("00000000-0000-0000-0000-00000000000{name}"),
        why: why.to_owned(),
    };
    let mut listed = vec![
        unreadable("4", "the record file is malformed: Cut"),
        unreadable("6", "the record is of another volume"),
        unreadable("A", "the name is not a volume ID"),
    ];
    listed.push(Unreadable {
        name: "not-a-volume".to_owned(),
        why: "the name is not a volume ID".to_owned(),
    });
    assert_eq!(report.unreadable, listed);
    assert_eq!(report.stale, ["00000000-0000-0000-0000-000000000003"]);
    let served = rig.spec(1);
    supervisor.serve(served.clone()).await.unwrap();
    let info = |spec: &VolumeSpec, phase, layers| VolumeInfo {
        volume: spec.id,
        holder: spec.holder.clone(),
        phase,
        layers,
        layer_without_key: layers > 0,
    };
    let list = |phase| VolumeList {
        volumes: vec![info(&served, phase, 0), info(&local, Phase::Stopping, 1)],
        stale: 1,
        unreadable: 4,
    };
    assert_eq!(supervisor.volumes().await.unwrap(), list(Phase::Serving));
    let first = supervisor.volumes_of("holder-a").await.unwrap();
    assert_eq!(first, [served.id]);
    assert_eq!(supervisor.volumes_of("holder-b").await.unwrap(), [local.id]);
    assert!(supervisor.volumes_of("holder-c").await.unwrap().is_empty());
    // A volume whose program is gone is still listed.
    let _ = supervisor
        .stop(served.id, StopMode::Forced)
        .await
        .unwrap()
        .seen();
    assert_eq!(supervisor.volumes().await.unwrap(), list(Phase::Stopping));
}

#[tokio::test]
async fn a_wrong_setting_is_refused_before_anything_is_read() {
    let changes: [(Change<Config>, &str); 6] = [
        (
            |config| config.volumes_root = "volumes".into(),
            "a root is not an absolute path",
        ),
        (
            |config| config.run_root = "run".into(),
            "a root is not an absolute path",
        ),
        (
            |config| config.run_root.push("a".repeat(80)),
            "the run root is too long for a socket path",
        ),
        (|config| config.boot_id.clear(), "the boot ID is empty"),
        (
            |config| config.device_id_count = 0,
            "the count of device IDs is zero",
        ),
        (
            |config| config.first_device_id = u32::MAX - 2,
            "the device IDs pass the largest number",
        ),
    ];
    for (change, wrong) in changes {
        let mut rig = Rig::new();
        change(&mut rig.config);
        let started = rig.try_start().await;
        assert!(
            matches!(started, Err(Error::Config(text)) if text == wrong),
            "{wrong}"
        );
    }
    // The end of the range of device IDs may be the largest number.
    let mut rig = Rig::new();
    (rig.config.first_device_id, rig.config.device_id_count) = (u32::MAX - 3, 3);
    rig.try_start().await.unwrap();
    std::fs::remove_dir(&rig.config.volumes_root).unwrap();
    assert!(matches!(rig.try_start().await, Err(Error::Root(_))));
}

#[tokio::test(start_paused = true)]
async fn the_longest_limit_is_no_limit_and_a_limit_of_zero_is_refused() {
    let limits: [fn(&mut Config) -> &mut Duration; 5] = [
        |config| &mut config.start_limit,
        |config| &mut config.control_limit,
        |config| &mut config.stop_limit,
        |config| &mut config.health_pause,
        |config| &mut config.close_limit,
    ];
    let mut longest = Rig::new();
    for limit in limits {
        let mut rig = Rig::new();
        *limit(&mut rig.config) = Duration::ZERO;
        assert!(matches!(
            rig.try_start().await,
            Err(Error::Config("a limit is zero"))
        ));
        *limit(&mut longest.config) = Duration::MAX;
    }
    assert_eq!(
        (after(Duration::MAX), after(Duration::ZERO)),
        (None, Some(Instant::now()))
    );
    let (supervisor, _) = longest.start().await;
    *lock(&longest.host.how) = How::Phantom;
    let serving = || says(MgrPhase::Serving, 7, 100);
    // The stop takes two: its question and its request.
    let script = [serving(), serving(), serving(), serving(), serving()];
    *lock(&longest.control.script) = Some(script.into());
    let spec = longest.spec(1);
    assert_eq!(supervisor.serve(spec.clone()).await.unwrap(), device(7));
    assert_eq!(supervisor.serve(spec.clone()).await.unwrap(), device(7));
    let stopped = supervisor
        .stop(spec.id, StopMode::Clean)
        .await
        .unwrap()
        .seen();
    assert_eq!((stopped.clean_answered, stopped.killed), (true, false));
    let kept = longest.kept(spec.id);
    supervisor.forget(spec.id, kept).await.unwrap();
    assert_eq!(longest.record(spec.id), None);
}

#[tokio::test]
async fn after_a_close_every_call_is_closed_and_nothing_is_written() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let (served, stopped) = (rig.spec(1), rig.spec(2));
    supervisor.serve(served.clone()).await.unwrap();
    supervisor.serve(stopped.clone()).await.unwrap();
    let _ = supervisor
        .stop(stopped.id, StopMode::Forced)
        .await
        .unwrap()
        .seen();
    supervisor.close().await.unwrap();
    supervisor.close().await.unwrap();
    let before = tree(&rig);
    rig.calls();
    let closed = |result: Result<(), Error>| matches!(result, Err(Error::Closed));
    let absent = Uuid::from_u128(9);
    assert!(closed(supervisor.serve(Rig::bare(3)).await.map(drop)));
    assert!(closed(supervisor.serve(served.clone()).await.map(drop)));
    let clean = supervisor.stop(served.id, StopMode::Clean).await;
    let forced = supervisor.stop(absent, StopMode::Forced).await;
    assert!(closed(clean.map(drop)) && closed(forced.map(drop)));
    assert!(closed(
        supervisor.forget(stopped.id, VolumeKept).await.map(drop)
    ));
    assert!(closed(
        supervisor.forget(absent, VolumeKept).await.map(drop)
    ));
    assert!(closed(supervisor.start().await.map(drop)));
    assert!(closed(supervisor.volumes().await.map(drop)));
    assert!(closed(supervisor.volumes_of("holder-a").await.map(drop)));
    assert_eq!(supervisor.endpoint(served.id), None);
    assert_eq!(tree(&rig), before);
    assert!(rig.calls().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_close_waits_for_the_step_that_writes_and_the_serve_that_it_cuts_is_closed() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    *lock(&rig.host.how) = How::Phantom;
    let serving = || says(MgrPhase::Serving, 7, 100);
    *lock(&rig.control.script) = Some([serving(), serving()].into());
    rig.host.held.store(true, SeqCst);
    let spec = rig.spec(1);
    let (one, other) = (supervisor.clone(), supervisor.clone());
    let serve = tokio::spawn(async move { one.serve(Rig::bare(1)).await });
    // The serve is in the host's start of the program: a step that writes.
    while lock(&rig.log).is_empty() && !serve.is_finished() {
        tokio::time::sleep(MS).await;
    }
    let close = tokio::spawn(async move { other.close().await });
    tokio::time::sleep(10 * SECOND).await;
    assert!(!close.is_finished());
    // A call that comes while the close waits is refused.
    let stopped = supervisor.stop(spec.id, StopMode::Forced).await;
    assert!(matches!(stopped, Err(Error::Closed)));
    let before = tree(&rig);
    rig.host.release.notify_one();
    close.await.unwrap().unwrap();
    // The serve was cut: no health call, no kill and no change of the
    // record came after the close.
    assert!(matches!(serve.await.unwrap(), Err(Error::Closed)));
    assert_eq!(rig.calls(), ["start 7 100 Some(Starting)"]);
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Starting));
    assert_eq!(tree(&rig), before);
}

/// A serve of volume 1 whose caller went away in the host's held start.
async fn cut_serve(rig: &Rig) -> (Supervisor, VolumeSpec) {
    let (supervisor, _) = rig.start().await;
    *lock(&rig.host.how) = How::Phantom;
    let serving = || says(MgrPhase::Serving, 7, 100);
    *lock(&rig.control.script) = Some([serving(), serving()].into());
    rig.host.held.store(true, SeqCst);
    let (spec, one) = (rig.spec(1), supervisor.clone());
    let caller = tokio::spawn(async move { one.serve(Rig::bare(1)).await });
    while lock(&rig.log).is_empty() && !caller.is_finished() {
        tokio::time::sleep(MS).await;
    }
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    assert_eq!(rig.calls(), ["start 7 100 Some(Starting)"]);
    (supervisor, spec)
}

#[tokio::test(start_paused = true)]
async fn a_serve_runs_to_its_end_when_its_caller_goes_away() {
    let rig = Rig::new();
    let (supervisor, spec) = cut_serve(&rig).await;
    rig.host.release.notify_one();
    tokio::time::sleep(SECOND).await;
    assert_eq!(supervisor.endpoint(spec.id), Some(device(7)));
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Serving));
    assert_eq!(rig.calls(), ["health", "number", "number", "health"]);
}

#[tokio::test(start_paused = true)]
async fn a_close_waits_for_the_step_of_a_serve_whose_caller_went_away() {
    let rig = Rig::new();
    let (supervisor, spec) = cut_serve(&rig).await;
    let close = tokio::spawn(async move { supervisor.close().await });
    tokio::time::sleep(10 * SECOND).await;
    assert!(!close.is_finished());
    rig.host.release.notify_one();
    close.await.unwrap().unwrap();
    let before = tree(&rig);
    tokio::time::sleep(SECOND).await;
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Starting));
    assert_eq!((tree(&rig), rig.calls().len()), (before, 0));
}

#[tokio::test(start_paused = true)]
async fn a_forget_runs_to_its_end_when_its_caller_goes_away() {
    let rig = Rig::new();
    let spec = rig.spec(1);
    // A record in phase stopping whose program is gone.
    put(&rig, &spec, BOOT, 7, Phase::Stopping);
    let (supervisor, _) = rig.start().await;
    rig.calls();
    rig.host.hold_state.store(true, SeqCst);
    let kept = rig.kept(spec.id);
    let caller = tokio::spawn(async move { supervisor.forget(spec.id, kept).await });
    let begin = Instant::now();
    while lock(&rig.log).is_empty() {
        assert!(begin.elapsed() < SECOND, "the forget asked nothing");
        tokio::time::sleep(MS).await;
    }
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    // The answer of the host is held, so nothing is removed yet.
    let before = tree(&rig);
    tokio::time::sleep(SECOND).await;
    assert_eq!(rig.calls(), ["state"]);
    assert_eq!(tree(&rig), before);
    rig.host.release.notify_one();
    let begin = Instant::now();
    while rig.record(spec.id).is_some() {
        assert!(begin.elapsed() < SECOND, "the forget did not go on");
        tokio::time::sleep(MS).await;
    }
    // The record is gone, and no other file.
    let record = rig.config.directory_of(spec.id).join(RECORD_FILE);
    let rest = before.into_iter().filter(|(path, _)| *path != record);
    assert_eq!(tree(&rig), rest.collect::<Vec<_>>());
    assert_eq!(rig.calls(), ["end 7 55"]);
}

#[tokio::test(start_paused = true)]
async fn a_host_that_never_returns_ends_a_start_and_a_kill_at_their_limits() {
    let mut rig = Rig::new();
    rig.config.stop_limit = 20 * SECOND;
    let (supervisor, _) = rig.start().await;
    rig.host.held.store(true, SeqCst);
    let (spec, begin) = (rig.spec(1), Instant::now());
    let cause = StartFailure::Host(NO_ANSWER.to_owned());
    let start = (failed(&supervisor, spec.clone()).await, begin.elapsed());
    assert_eq!(start, (Some((cause.clone(), false)), 30 * SECOND));
    let calls = rig.calls();
    assert_eq!(calls[calls.len() - 2..], [KILL_AT_START, "end 7 100"]);
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Stopping));
    // A kill that never returns: the host is not asked whether the program runs.
    rig.host.hang_kill.store(true, SeqCst);
    let stopped = supervisor.stop(spec.id, StopMode::Forced).await;
    assert!(matches!(stopped, Err(Error::StillRunning { volume }) if volume == spec.id));
    assert_eq!(begin.elapsed(), 50 * SECOND);
    assert_eq!(rig.calls(), ["health", KILL]);
    // A start that fails at its limit, and then its kill at the stop limit.
    let start = (failed(&supervisor, rig.spec(2)).await, begin.elapsed());
    assert_eq!(start, (Some((cause, true)), 100 * SECOND));
}

#[tokio::test]
async fn a_record_that_cannot_move_to_serving_fails_the_start_and_keeps_every_file() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    let away = rig.temp.path().join("away");
    // The volume's directory is moved away when the device is named.
    *lock(&rig.devices.moves) = Some((rig.config.directory_of(spec.id), away.clone()));
    let cause = StartFailure::Record("the directory does not exist".to_owned());
    let start = failed(&supervisor, spec.clone()).await;
    assert_eq!(start, Some((cause, false)));
    let killed = "stop kill=true None endpoint=false";
    assert_eq!(rig.calls().pop().as_deref(), Some(killed));
    assert_eq!(supervisor.endpoint(spec.id), None);
    // The move to stopping failed too: the record still says starting.
    let record = RecordDir::open(&away).unwrap().read(BOOT).unwrap();
    assert_eq!(record, written(&spec, 7, 100, Phase::Starting));
    assert_eq!(std::fs::read_dir(&away).unwrap().count(), 3);
    let data = std::fs::read(away.join("write.data")).unwrap();
    assert_eq!(data, b"made-up bytes");
}

#[tokio::test(start_paused = true)]
async fn a_supervisor_writes_nothing_by_itself_before_and_after_its_start() {
    let rig = Rig::new();
    put(&rig, &rig.spec(1), BOOT, 7, Phase::Starting);
    let (supervisor, _) = rig.opened().await;
    let before = tree(&rig);
    rig.calls();
    tokio::time::sleep(3600 * SECOND).await;
    assert_eq!((tree(&rig), rig.calls().len()), (before.clone(), 0));
    // Nothing here is of another boot, so the start has no work.
    supervisor.start().await.unwrap();
    tokio::time::sleep(3600 * SECOND).await;
    assert_eq!((tree(&rig), rig.calls().len()), (before, 0));
}

/// The next change of a record ends as a failed directory sync does.
fn fail_next_change(supervisor: &Supervisor) {
    supervisor.inner.fail_next_change.store(true, SeqCst);
}

async fn adv_first_records(fault: bool) {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let (one, two) = (rig.spec(1), rig.spec(2));
    if fault {
        fail_next_change(&supervisor);
        let first = supervisor.serve(one.clone()).await;
        assert!(matches!(first, Err(Error::Record { .. })), "{first:?}");
    }
    supervisor.serve(two.clone()).await.unwrap();
    // With the fault this is the repeat of the failed call.
    let _ = supervisor.serve(one.clone()).await;
    let ids = (
        rig.record(one.id).map(|record| record.device_id),
        rig.record(two.id).map(|record| record.device_id),
    );
    assert_ne!(ids.0, ids.1, "two records of this boot hold one device ID");
}

#[tokio::test]
async fn adv_a_failed_sync_of_the_first_record_keeps_its_device_id() {
    adv_first_records(true).await;
}

#[tokio::test]
async fn adv_control_two_first_records_hold_two_device_ids() {
    adv_first_records(false).await;
}

async fn adv_forget_twice(fault: bool) {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let one = rig.spec(1);
    supervisor.serve(one.clone()).await.unwrap();
    let _ = supervisor
        .stop(one.id, StopMode::Clean)
        .await
        .unwrap()
        .seen();
    if fault {
        fail_next_change(&supervisor);
        supervisor
            .forget(one.id, rig.kept(one.id))
            .await
            .unwrap_err();
    }
    supervisor.forget(one.id, rig.kept(one.id)).await.unwrap();
    assert_eq!(rig.record(one.id), None);
    for number in 2..=4 {
        let served = supervisor.serve(rig.spec(number)).await;
        assert!(served.is_ok(), "volume {number} of 3 in a range of 3");
    }
}

#[tokio::test]
async fn adv_a_repeated_forget_after_a_failed_sync_gives_the_device_id_back() {
    adv_forget_twice(true).await;
}

#[tokio::test]
async fn adv_control_a_forget_gives_the_device_id_back() {
    adv_forget_twice(false).await;
}

#[tokio::test]
async fn after_a_failed_sync_of_a_first_record_a_new_supervisor_finds_no_device_id_twice() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    fail_next_change(&supervisor);
    let first = supervisor.serve(rig.spec(1)).await;
    assert!(matches!(first, Err(Error::Record { .. })), "{first:?}");
    supervisor.serve(rig.spec(2)).await.unwrap();
    supervisor.close().await.unwrap();
    let (again, _) = rig.start().await;
    again.serve(rig.spec(3)).await.unwrap();
    let id = |number| {
        rig.record(Uuid::from_u128(number))
            .map(|record| record.device_id)
    };
    assert_eq!([id(1), id(2), id(3)], [Some(7), Some(8), Some(9)]);
}

#[tokio::test]
async fn a_forget_of_a_volume_whose_record_is_gone_gives_the_device_id_back() {
    let mut rig = Rig::new();
    rig.config.device_id_count = 1;
    let (supervisor, _) = rig.start().await;
    let one = rig.spec(1);
    supervisor.serve(one.clone()).await.unwrap();
    let _ = supervisor
        .stop(one.id, StopMode::Forced)
        .await
        .unwrap()
        .seen();
    std::fs::remove_file(rig.config.directory_of(one.id).join(RECORD_FILE)).unwrap();
    supervisor.forget(one.id, VolumeKept).await.unwrap();
    assert_eq!(supervisor.serve(rig.spec(2)).await.unwrap(), device(7));
}

/// Makes the `nth` read of a record from now on fail, and only that one.
fn fail_read(supervisor: &Supervisor, nth: usize) {
    supervisor.inner.reads_to_a_failure.store(nth, SeqCst);
}

#[tokio::test]
async fn a_first_record_that_cannot_be_read_after_its_failed_sync_holds_its_device_id() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let one = rig.spec(1);
    fail_next_change(&supervisor);
    // The serve reads first; the read that fails is the one after the sync.
    fail_read(&supervisor, 2);
    let first = supervisor.serve(one.clone()).await;
    assert!(matches!(first, Err(Error::Record { .. })), "{first:?}");
    assert_eq!(supervisor.serve(rig.spec(2)).await.unwrap(), device(8));
    assert_eq!(rig.record(one.id).map(|record| record.device_id), Some(7));
    assert_eq!(supervisor.serve(one).await.unwrap(), device(7));
}

#[tokio::test]
async fn a_record_that_cannot_be_read_after_its_failed_removal_holds_its_device_id() {
    let mut rig = Rig::new();
    rig.config.device_id_count = 1;
    let (supervisor, _) = rig.start().await;
    let one = rig.spec(1);
    supervisor.serve(one.clone()).await.unwrap();
    let limit = std::time::Duration::from_secs(1);
    supervisor.rest(one.id, limit).await.unwrap();
    let _ = supervisor
        .stop(one.id, StopMode::Clean)
        .await
        .unwrap()
        .seen();
    fail_next_change(&supervisor);
    // The forget reads first and again before the removal; the read that
    // fails is the one after the sync.
    fail_read(&supervisor, 3);
    let forgotten = supervisor.forget(one.id, rig.kept(one.id)).await;
    assert!(
        matches!(forgotten, Err(Error::Record { .. })),
        "{forgotten:?}"
    );
    // No read fails from here on, also when the forget made no second one.
    fail_read(&supervisor, 0);
    let two = rig.spec(2);
    let second = supervisor.serve(two.clone()).await;
    assert!(
        matches!(second, Err(Error::NoDeviceId { .. })),
        "{second:?}"
    );
    supervisor.forget(one.id, rig.kept(one.id)).await.unwrap();
    assert_eq!(supervisor.serve(two).await.unwrap(), device(7));
}

#[tokio::test]
async fn a_failed_removal_that_leaves_no_record_gives_the_device_id_back_at_once() {
    let mut rig = Rig::new();
    rig.config.device_id_count = 1;
    let (supervisor, _) = rig.start().await;
    let one = rig.spec(1);
    supervisor.serve(one.clone()).await.unwrap();
    let _ = supervisor
        .stop(one.id, StopMode::Clean)
        .await
        .unwrap()
        .seen();
    fail_next_change(&supervisor);
    let forgotten = supervisor.forget(one.id, rig.kept(one.id)).await;
    assert!(
        matches!(forgotten, Err(Error::Record { .. })),
        "{forgotten:?}"
    );
    assert_eq!(rig.record(one.id), None);
    assert_eq!(supervisor.serve(rig.spec(2)).await.unwrap(), device(7));
}

/// A started supervisor that serves volume 1.
async fn serving(rig: &Rig) -> (Supervisor, VolumeSpec) {
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    rig.calls();
    (supervisor, spec)
}

/// Leaves volume 1 as a process that ended after the host's start left it:
/// the record starts and the program runs.
async fn cut_start(rig: &Rig) -> (Supervisor, VolumeSpec) {
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    let told = Arc::new(Notify::new());
    *lock(&supervisor.inner.stop_at) = Some((Cut::ServeStarted, Arc::clone(&told)));
    let (one, again) = (supervisor.clone(), spec.clone());
    // The verb's own task stops at the step and holds the volume's lock, so
    // a new supervisor takes the volume on.
    let cut = tokio::spawn(async move { one.serve(again).await });
    told.notified().await;
    assert!(!cut.is_finished());
    let (next, _) = rig.start().await;
    rig.calls();
    (next, spec)
}

fn device_error<T>(result: Result<T, Error>) -> String {
    match result {
        Err(Error::Device { source, .. }) => source.to_string(),
        Err(error) => format!("another error: {error:?}"),
        Ok(_) => "no error".to_owned(),
    }
}

/// The calls that asked for an end of a device.
fn ends(rig: &Rig) -> Vec<String> {
    let mut calls = rig.calls();
    calls.retain(|call| call.starts_with("end "));
    calls
}

#[tokio::test]
async fn a_forced_stop_ends_the_device_after_the_program_is_gone() {
    let rig = Rig::new();
    let (supervisor, spec) = serving(&rig).await;
    let stopped = supervisor
        .stop(spec.id, StopMode::Forced)
        .await
        .unwrap()
        .seen();
    assert_eq!(stopped.device, DeviceEnd::Ended);
    assert_eq!(rig.calls(), ["health", KILL, "state", "end 7 100"]);
}

#[tokio::test]
async fn a_stop_whose_device_end_fails_is_an_error_and_a_repeat_ends_it() {
    let rig = Rig::new();
    let (supervisor, spec) = serving(&rig).await;
    rig.devices.fail_end.store(true, SeqCst);
    let stopped = supervisor.stop(spec.id, StopMode::Forced).await;
    assert_eq!(device_error(stopped), "a made-up failure of the end");
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Stopping));
    rig.devices.fail_end.store(false, SeqCst);
    let stopped = supervisor
        .stop(spec.id, StopMode::Forced)
        .await
        .unwrap()
        .seen();
    assert_eq!(stopped.device, DeviceEnd::Ended);
    assert_eq!(ends(&rig), ["end 7 100", "end 7 100"]);
}

#[tokio::test]
async fn forget_keeps_the_record_and_the_device_id_until_the_device_is_ended() {
    let rig = Rig::new();
    let (supervisor, spec) = serving(&rig).await;
    rig.devices.fail_end.store(true, SeqCst);
    supervisor
        .stop(spec.id, StopMode::Forced)
        .await
        .unwrap_err();
    let forgotten = supervisor.forget(spec.id, rig.kept(spec.id)).await;
    assert_eq!(device_error(forgotten), "a made-up failure of the end");
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Stopping));
    assert_eq!(supervisor.serve(rig.spec(2)).await.unwrap(), device(8));
    rig.devices.fail_end.store(false, SeqCst);
    rig.devices.not_there.store(true, SeqCst);
    let forgotten = supervisor.forget(spec.id, rig.kept(spec.id)).await.unwrap();
    assert_eq!(forgotten, DeviceEnd::NotThere);
    assert_eq!(rig.record(spec.id), None);
    assert_eq!(supervisor.serve(rig.spec(3)).await.unwrap(), device(7));
}

#[tokio::test]
async fn a_repeated_serve_whose_program_is_gone_ends_the_old_device_before_the_start() {
    let rig = Rig::new();
    let spec = rig.spec(1);
    put(&rig, &spec, BOOT, 7, Phase::Starting);
    let (supervisor, _) = rig.start().await;
    rig.calls();
    supervisor.serve(spec).await.unwrap();
    let start = "start 7 100 Some(Starting)";
    assert_eq!(rig.calls()[..3], ["state", "end 7 55", start]);
}

#[tokio::test]
async fn a_repeated_serve_whose_program_runs_ends_no_device() {
    let rig = Rig::new();
    let (supervisor, spec) = cut_start(&rig).await;
    assert_eq!(supervisor.serve(spec).await.unwrap(), device(7));
    assert!(ends(&rig).is_empty());
}

#[tokio::test]
async fn a_device_with_another_owner_tag_is_never_ended() {
    let rig = Rig::new();
    let (supervisor, spec) = serving(&rig).await;
    *lock(&rig.devices.tag) = Some(9);
    // Ours is gone: the number holds another's. Nothing of that one ends.
    let stopped = supervisor.stop(spec.id, StopMode::Clean).await.unwrap();
    assert_eq!(stopped.seen().device, DeviceEnd::NotOurs);
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Stopping));
    // The fill got the record's tag to compare.
    assert_eq!(ends(&rig), ["end 7 100"]);
    let kept = supervisor.forget(spec.id, rig.kept(spec.id)).await;
    // A forget that keeps the volume ends here too, and ends no device.
    assert_eq!(kept.unwrap(), DeviceEnd::NotOurs);
    assert_eq!(rig.record(spec.id), None);
    assert!(lock(&rig.devices.ended).is_empty());
    // A record that failed as not ours is stopped and forgotten, and its
    // device ID stays held.
    let failed = rig.spec(2);
    assert_eq!(supervisor.serve(failed.clone()).await.unwrap(), device(8));
    let record = rig.record(failed.id).unwrap();
    let dir = RecordDir::open(&rig.config.directory_of(failed.id)).unwrap();
    dir.set_phase(&record.identity(), Phase::Failed(FailReason::NotOurs))
        .unwrap();
    let stopped = supervisor
        .stop(failed.id, StopMode::Clean)
        .await
        .unwrap()
        .seen();
    assert_eq!(stopped.device, DeviceEnd::NotOurs);
    let forgotten = supervisor.forget(failed.id, VolumeDeleted).await.unwrap();
    assert_eq!(forgotten, DeviceEnd::NotOurs);
    // Through every stop and forget here, no device was ended.
    assert!(lock(&rig.devices.ended).is_empty());
    assert_eq!(rig.record(failed.id), None);
    assert_eq!(supervisor.serve(rig.spec(3)).await.unwrap(), device(9));
}

#[tokio::test(start_paused = true)]
async fn a_device_end_that_hangs_ends_at_its_limit() {
    let rig = Rig::new();
    let (supervisor, spec) = serving(&rig).await;
    rig.devices.hang_end.store(true, SeqCst);
    let begin = Instant::now();
    let stop = supervisor.stop(spec.id, StopMode::Clean);
    let stopped = tokio::time::timeout(60 * SECOND, stop).await;
    let stopped = stopped.expect("the stop has no limit").unwrap().seen();
    assert_eq!(stopped.device, DeviceEnd::NotInTime);
    assert_eq!(begin.elapsed().as_secs(), 10);
    // The record and the device ID stay, and no second call is made while the
    // first one runs.
    let forgotten = supervisor.forget(spec.id, rig.kept(spec.id)).await.unwrap();
    assert_eq!(forgotten, DeviceEnd::NotInTime);
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Stopping));
    assert_eq!(ends(&rig), ["end 7 100"]);
    assert_eq!(supervisor.serve(rig.spec(2)).await.unwrap(), device(8));
}

#[tokio::test]
async fn a_serve_starts_nothing_while_the_end_of_the_old_device_has_no_answer() {
    let mut rig = Rig::new();
    rig.config.device_limit = 20 * MS;
    let spec = rig.spec(1);
    put(&rig, &spec, BOOT, 7, Phase::Starting);
    let (supervisor, _) = rig.start().await;
    rig.calls();
    rig.devices.hang_end.store(true, SeqCst);
    for _ in 0..2 {
        let served = supervisor.serve(spec.clone()).await;
        assert_eq!(device_error(served), NO_ANSWER);
    }
    assert_eq!(rig.calls(), ["state", "end 7 55", "state"]);
}

#[tokio::test]
async fn a_serve_starts_nothing_while_the_old_device_cannot_be_ended() {
    let rig = Rig::new();
    let spec = rig.spec(1);
    put(&rig, &spec, BOOT, 7, Phase::Starting);
    let (supervisor, _) = rig.start().await;
    rig.calls();
    rig.devices.fail_end.store(true, SeqCst);
    let served = supervisor.serve(spec.clone()).await;
    assert!(matches!(served, Err(Error::Device { .. })), "{served:?}");
    assert_eq!(rig.calls(), ["state", "end 7 55"]);
    rig.devices.fail_end.store(false, SeqCst);
    supervisor.serve(spec).await.unwrap();
    let start = "start 7 100 Some(Starting)";
    assert_eq!(rig.calls()[..3], ["state", "end 7 55", start]);
}

#[tokio::test]
async fn a_device_end_holds_no_lock_of_the_volume() {
    let mut rig = Rig::new();
    rig.config.device_limit = Duration::MAX;
    let (supervisor, spec) = serving(&rig).await;
    rig.devices.hang_end.store(true, SeqCst);
    let (one, id) = (supervisor.clone(), spec.id);
    let stop = tokio::spawn(async move { one.stop(id, StopMode::Forced).await });
    while !lock(&rig.log).iter().any(|call| call.starts_with("end ")) && !stop.is_finished() {
        tokio::time::sleep(MS).await;
    }
    // Another verb of the same volume takes its lock and answers.
    let served = tokio::time::timeout(10 * SECOND, supervisor.serve(spec)).await;
    let served = served.expect("the serve waited for the end of the device");
    assert!(matches!(
        served,
        Err(Error::Refused {
            why: Why::Ended,
            ..
        })
    ));
    assert!(!stop.is_finished());
}

#[tokio::test]
async fn a_stop_and_a_forget_drop_the_descriptor_before_the_device_ends() {
    let rig = Rig::new();
    let (supervisor, spec) = serving(&rig).await;
    let other = rig.spec(2);
    supervisor.serve(other.clone()).await.unwrap();
    // At each end, whether the closes of the ended volumes have begun.
    let (syncs, seen) = (Arc::clone(&rig.sync.syncs), Arc::default());
    let want = Arc::new(AtomicU64::new(1));
    let probe = {
        let (seen, want): (Arc<std::sync::Mutex<Vec<bool>>>, _) =
            (Arc::clone(&seen), Arc::clone(&want));
        move || {
            let closed = Syncs::reaches(&syncs.closed, want.load(SeqCst));
            lock(&seen).push(closed);
        }
    };
    *lock(&rig.devices.at_end) = Some(Arc::new(probe));
    let _ = supervisor
        .stop(spec.id, StopMode::Forced)
        .await
        .unwrap()
        .seen();
    // A forget with no stop before it: a failed volume whose program died
    // still holds its descriptor.
    supervisor.fail_flush(other.id).await.unwrap();
    rig.host.die(other.id);
    want.store(2, SeqCst);
    supervisor.forget(other.id, VolumeDeleted).await.unwrap();
    assert_eq!(*lock(&seen), [true, true]);
}

#[tokio::test]
async fn a_forget_keeps_the_record_of_a_flush_that_failed_while_the_device_ended() {
    let rig = Rig::new();
    let (supervisor, spec) = serving(&rig).await;
    let _ = supervisor
        .stop(spec.id, StopMode::Clean)
        .await
        .unwrap()
        .seen();
    // While the device ends, a flush fails, and the first write of that
    // gives an error.
    let (one, id) = (supervisor.clone(), spec.id);
    *lock(&rig.devices.at_end) = Some(Arc::new(move || {
        one.inner.entries().get_mut(&id).unwrap().flush_failed = true;
        fail_next_change(&one);
    }));
    let forgotten = supervisor.forget(spec.id, rig.kept(spec.id)).await;
    assert!(
        matches!(forgotten, Err(Error::Record { .. })),
        "{forgotten:?}"
    );
    let failed = Phase::Failed(FailReason::FlushFailed);
    assert_eq!(phase_of(&rig, spec.id), Some(failed));
}

/// Whether the forget found a flush that the record did not say yet.
fn found_a_flush(forgotten: &Result<DeviceEnd, Error>) -> bool {
    let failed = Phase::Failed(FailReason::FlushFailed);
    matches!(forgotten, Err(Error::Refused { phase, why: Why::JustFailed, .. }) if *phase == failed)
}

#[tokio::test]
async fn a_forget_that_writes_a_failed_flush_keeps_the_record_until_the_next_one() {
    let rig = Rig::new();
    let (supervisor, spec) = serving(&rig).await;
    let _ = supervisor
        .stop(spec.id, StopMode::Forced)
        .await
        .unwrap()
        .seen();
    lock(&supervisor.inner.unwritable).insert(spec.id);
    supervisor.fail_flush(spec.id).await.unwrap_err();
    lock(&supervisor.inner.unwritable).remove(&spec.id);
    rig.calls();
    let forgotten = supervisor.forget(spec.id, rig.kept(spec.id)).await;
    assert!(found_a_flush(&forgotten), "{forgotten:?}");
    let failed = FailReason::FlushFailed;
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Failed(failed)));
    assert_eq!(supervisor.state(spec.id), Some(VolumeState::Failed(failed)));
    assert!(ends(&rig).is_empty());
    assert_eq!(supervisor.serve(rig.spec(2)).await.unwrap(), device(8));
    let forgotten = supervisor.forget(spec.id, VolumeDeleted).await.unwrap();
    assert_eq!(forgotten, DeviceEnd::Ended);
    assert_eq!(rig.record(spec.id), None);
    assert_eq!(supervisor.serve(rig.spec(3)).await.unwrap(), device(7));
}

#[tokio::test]
async fn a_forget_keeps_the_record_of_a_flush_it_finds_after_the_device_ended() {
    let rig = Rig::new();
    let (supervisor, spec) = serving(&rig).await;
    let _ = supervisor
        .stop(spec.id, StopMode::Clean)
        .await
        .unwrap()
        .seen();
    rig.calls();
    let (one, id) = (supervisor.clone(), spec.id);
    *lock(&rig.devices.at_end) = Some(Arc::new(move || {
        one.inner.entries().get_mut(&id).unwrap().flush_failed = true;
    }));
    let forgotten = supervisor.forget(spec.id, rig.kept(spec.id)).await;
    *lock(&rig.devices.at_end) = None;
    assert!(found_a_flush(&forgotten), "{forgotten:?}");
    let failed = FailReason::FlushFailed;
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Failed(failed)));
    assert_eq!(supervisor.state(spec.id), Some(VolumeState::Failed(failed)));
    assert_eq!(ends(&rig), ["end 7 100"]);
    assert_eq!(supervisor.serve(rig.spec(2)).await.unwrap(), device(8));
    rig.calls();
    // The next forget asks for the end again; the device is not there.
    rig.devices.not_there.store(true, SeqCst);
    let forgotten = supervisor.forget(spec.id, VolumeDeleted).await.unwrap();
    assert_eq!(forgotten, DeviceEnd::NotThere);
    assert_eq!(ends(&rig), ["end 7 100"]);
    assert_eq!(rig.record(spec.id), None);
}

#[tokio::test]
async fn a_forget_finds_a_flush_that_failed_while_the_end_found_no_device() {
    let rig = Rig::new();
    let (supervisor, spec) = serving(&rig).await;
    let _ = supervisor
        .stop(spec.id, StopMode::Clean)
        .await
        .unwrap()
        .seen();
    rig.devices.not_there.store(true, SeqCst);
    let (one, id) = (supervisor.clone(), spec.id);
    *lock(&rig.devices.at_end) = Some(Arc::new(move || {
        one.inner.entries().get_mut(&id).unwrap().flush_failed = true;
    }));
    let forgotten = supervisor.forget(spec.id, rig.kept(spec.id)).await;
    assert!(found_a_flush(&forgotten), "{forgotten:?}");
    let failed = Phase::Failed(FailReason::FlushFailed);
    assert_eq!(phase_of(&rig, spec.id), Some(failed));
}

#[tokio::test(start_paused = true)]
async fn a_close_waits_for_the_end_of_a_device() {
    for verb in ["stop", "forget", "serve"] {
        let mut rig = Rig::new();
        rig.config.device_limit = 10 * SECOND;
        rig.config.close_limit = 60 * SECOND;
        let spec = rig.spec(1);
        if verb == "serve" {
            put(&rig, &spec, BOOT, 7, Phase::Starting);
        }
        let (supervisor, _) = rig.start().await;
        if verb != "serve" {
            supervisor.serve(spec.clone()).await.unwrap();
        }
        if verb == "forget" {
            let _ = supervisor
                .stop(spec.id, StopMode::Clean)
                .await
                .unwrap()
                .seen();
        }
        rig.calls();
        rig.devices.hang_end.store(true, SeqCst);
        let one = supervisor.clone();
        let mode = match verb {
            "forget" => rig.kept(spec.id),
            _ => VolumeKept,
        };
        let call = tokio::spawn(async move {
            match verb {
                "stop" => one.stop(spec.id, StopMode::Forced).await.map(drop),
                "forget" => one.forget(spec.id, mode).await.map(drop),
                _ => one.serve(spec).await.map(drop),
            }
        });
        while !rig.calls().iter().any(|call| call.starts_with("end ")) {
            tokio::time::sleep(MS).await;
        }
        let close = tokio::spawn(async move { supervisor.close().await });
        tokio::time::sleep(5 * SECOND).await;
        assert!(!close.is_finished(), "{verb}");
        close.await.unwrap().unwrap();
        // The end has no answer: the serve is an error, the others are not.
        assert_eq!(call.await.unwrap().is_err(), verb == "serve", "{verb}");
    }
}

/// A repeat of the serve of a record that starts, with its program gone. It
/// waits once the old device is ended, before it looks at the record again.
async fn held_serve(
    rig: &Rig,
) -> (
    Supervisor,
    VolumeSpec,
    tokio::task::JoinHandle<Result<crate::Endpoint, Error>>,
) {
    let (supervisor, spec) = cut_start(rig).await;
    rig.host.die(spec.id);
    let told = Arc::new(Notify::new());
    *lock(&supervisor.inner.stop_at) = Some((Cut::ServeDeviceEnded, Arc::clone(&told)));
    let (one, again) = (supervisor.clone(), spec.clone());
    let served = tokio::spawn(async move { one.serve(again).await });
    told.notified().await;
    (supervisor, spec, served)
}

#[tokio::test]
async fn a_serve_that_waited_for_the_old_device_makes_no_volume_after_a_forget() {
    let rig = Rig::new();
    let (supervisor, spec, served) = held_serve(&rig).await;
    let _ = supervisor
        .stop(spec.id, StopMode::Forced)
        .await
        .unwrap()
        .seen();
    supervisor.forget(spec.id, rig.kept(spec.id)).await.unwrap();
    rig.calls();
    supervisor.inner.go.notify_one();
    let served = served.await.unwrap();
    let refused = matches!(served, Err(Error::NoRecord { volume }) if volume == spec.id);
    assert!(refused, "{served:?}");
    assert_eq!(rig.record(spec.id), None);
    assert_eq!(supervisor.state(spec.id), None);
    assert!(rig.calls().is_empty());
}

#[tokio::test]
async fn a_serve_that_waited_for_the_old_device_goes_on_with_its_record() {
    let rig = Rig::new();
    let (supervisor, spec, served) = held_serve(&rig).await;
    supervisor.inner.go.notify_one();
    assert_eq!(served.await.unwrap().unwrap(), device(7));
    assert_eq!(supervisor.endpoint(spec.id), Some(device(7)));
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Serving));
}

#[tokio::test]
async fn a_serve_that_waited_for_the_old_device_leaves_a_record_that_replaced_its_own() {
    let rig = Rig::new();
    let (supervisor, spec, served) = held_serve(&rig).await;
    let _ = supervisor
        .stop(spec.id, StopMode::Forced)
        .await
        .unwrap()
        .seen();
    supervisor.forget(spec.id, rig.kept(spec.id)).await.unwrap();
    // The caller makes a new write file before it serves again.
    let data = rig.config.directory_of(spec.id).join(&spec.write.data);
    std::fs::write(data, b"made-up bytes").unwrap();
    supervisor.serve(spec.clone()).await.unwrap();
    let new = rig.record(spec.id);
    rig.calls();
    supervisor.inner.go.notify_one();
    let served = served.await.unwrap();
    let refused = matches!(
        served,
        Err(Error::Refused {
            why: Why::Ended,
            ..
        })
    );
    assert!(refused, "{served:?}");
    assert_eq!(rig.record(spec.id), new);
    assert_eq!(supervisor.endpoint(spec.id), Some(device(7)));
    assert!(rig.calls().is_empty());
}

#[tokio::test]
async fn the_volumes_root_is_synced_before_the_record_is_written() {
    use std::os::unix::fs::MetadataExt as _;
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    // No directory yet: the serve makes it.
    let spec = Rig::bare(1);
    let directory = rig.config.directory_of(spec.id);
    let root = std::fs::metadata(&rig.config.volumes_root).unwrap().ino();
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let at_sync = |fails: bool| -> RootSync {
        let (seen, directory) = (Arc::clone(&seen), directory.clone());
        Arc::new(move |synced: &std::fs::File| {
            let (made, written) = (directory.is_dir(), directory.join(RECORD_FILE).exists());
            lock(&seen).push((synced.metadata()?.ino() == root, made, written));
            match fails {
                true => Err(std::io::Error::other("a test failed this sync")),
                false => Ok(()),
            }
        })
    };
    rig.calls();
    *lock(&supervisor.inner.at_root_sync) = Some(at_sync(true));
    let served = supervisor.serve(spec.clone()).await;
    assert!(matches!(served, Err(Error::Directory { .. })), "{served:?}");
    assert!(!directory.join(RECORD_FILE).exists());
    assert!(rig.calls().is_empty());
    // The directory is there now, and its name is synced all the same.
    std::fs::write(directory.join(&spec.write.data), b"made-up bytes").unwrap();
    *lock(&supervisor.inner.at_root_sync) = Some(at_sync(false));
    assert_eq!(supervisor.serve(spec).await.unwrap(), device(7));
    assert_eq!(*lock(&seen), [(true, true, false), (true, true, false)]);
}

#[tokio::test]
async fn a_serve_with_no_owner_tag_writes_nothing_and_takes_no_device_id() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    rig.calls();
    rig.tags.fail_once.store(true, SeqCst);
    let spec = Rig::bare(1);
    let served = supervisor.serve(spec.clone()).await;
    let named = matches!(&served, Err(Error::Tag { volume, .. }) if *volume == spec.id);
    assert!(named, "{served:?}");
    let said = served.unwrap_err().to_string();
    assert!(said.contains(&spec.id.to_string()), "{said}");
    assert!(!rig.config.directory_of(spec.id).exists());
    assert!(rig.calls().is_empty());
    assert_eq!(supervisor.state(spec.id), None);
    assert_eq!(supervisor.serve(rig.spec(1)).await.unwrap(), device(7));
}

#[tokio::test]
async fn a_failed_start_whose_program_could_not_be_killed_starts_no_second_one() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    // The program runs, fails the start and outlives its kill.
    *lock(&rig.host.how) = How::WrongTag;
    rig.host.fail_kill.store(true, SeqCst);
    let start = failed(&supervisor, spec.clone()).await;
    assert_eq!(start, Some((not_ours(7, 101), true)));
    rig.calls();
    let again = supervisor.serve(spec.clone()).await;
    assert_eq!(refused(again), Some((Phase::Stopping, Why::Ended)));
    assert!(rig.calls().is_empty());
    let forgotten = supervisor.forget(spec.id, rig.kept(spec.id)).await;
    let running = matches!(forgotten, Err(Error::StillRunning { volume }) if volume == spec.id);
    assert!(running, "{forgotten:?}");
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Stopping));
}

#[tokio::test]
async fn a_repeat_serve_whose_host_cannot_say_starts_nothing() {
    // The host's answer is an error, or it gives none.
    for mute in [false, true] {
        let mut rig = Rig::new();
        rig.config.control_limit = 100 * MS;
        let spec = rig.spec(1);
        put(&rig, &spec, BOOT, 7, Phase::Starting);
        let (supervisor, _) = rig.start().await;
        rig.calls();
        rig.host.fail_state.store(!mute, SeqCst);
        rig.host.mute.store(mute, SeqCst);
        let served = supervisor.serve(spec.clone()).await;
        let host = matches!(served, Err(Error::Host { volume, .. }) if volume == spec.id);
        assert!(host, "{served:?}");
        assert_eq!(rig.calls(), ["state"]);
        assert_eq!(rig.record(spec.id), written(&spec, 7, 55, Phase::Starting));
    }
}

#[tokio::test]
async fn a_record_that_starts_has_no_endpoint() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    let told = Arc::new(Notify::new());
    *lock(&supervisor.inner.stop_at) = Some((Cut::ServeStarted, Arc::clone(&told)));
    let (one, again) = (supervisor.clone(), spec.clone());
    let cut = tokio::spawn(async move { one.serve(again).await });
    told.notified().await;
    assert!(!cut.is_finished());
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Starting));
    assert_eq!(supervisor.endpoint(spec.id), None);
    // A new supervisor over the record and the running program.
    let (next, report) = rig.start().await;
    let found = Found::Starting { running: true };
    assert_eq!(report.volumes, [(spec.id, found)]);
    assert_eq!(next.endpoint(spec.id), None);
}

fn is_busy<T>(result: &Result<T, Error>) -> bool {
    matches!(
        result,
        Err(Error::Record {
            source: RecordError::Busy,
            ..
        })
    )
}

/// Holds the lock of the volume's record from its `nth` change from here on,
/// for a little longer than one change waits for it.
fn lock_at_change(supervisor: &Supervisor, directory: PathBuf, nth: usize) {
    let changes = AtomicUsize::new(0);
    let hook = move || {
        if changes.fetch_add(1, SeqCst) + 1 == nth {
            let file = std::fs::File::open(directory.join(LOCK_FILE))?;
            // Waited for, not tried: a process that another test starts holds,
            // for a moment, a copy of every open file, the last lock also.
            file.lock()?;
            std::thread::spawn(move || {
                std::thread::sleep(2500 * MS);
                drop(file);
            });
        }
        Ok(())
    };
    *lock(&supervisor.inner.at_change) = Some(Arc::new(hook));
}

#[tokio::test]
async fn a_busy_record_at_the_move_to_serving_does_not_end_a_good_start() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    // The first change writes the record, the second moves it to serving.
    lock_at_change(&supervisor, rig.config.directory_of(spec.id), 2);
    assert_eq!(supervisor.serve(spec.clone()).await.unwrap(), device(7));
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Serving));
    let calls = rig.calls();
    assert!(
        !calls.iter().any(|call| call.starts_with("kill")),
        "{calls:?}"
    );
}

#[tokio::test]
async fn a_record_busy_past_the_start_limit_is_told_and_the_same_serve_goes_on() {
    let mut rig = Rig::new();
    rig.config.start_limit = SECOND;
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    lock_at_change(&supervisor, rig.config.directory_of(spec.id), 2);
    let refused = supervisor.serve(spec.clone()).await;
    assert!(is_busy(&refused), "{refused:?}");
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Starting));
    let calls = rig.calls();
    assert!(
        !calls.iter().any(|call| call.starts_with("kill")),
        "{calls:?}"
    );
    assert_eq!(supervisor.serve(spec.clone()).await.unwrap(), device(7));
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Serving));
}

#[tokio::test]
async fn a_serve_again_that_stays_busy_at_the_move_to_serving_goes_on_with_a_serve() {
    let mut rig = Rig::new();
    rig.config.start_limit = SECOND;
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let _ = supervisor
        .stop(spec.id, StopMode::Forced)
        .await
        .unwrap()
        .seen();
    rig.calls();
    // The first change moves the record to starting, the second to serving.
    lock_at_change(&supervisor, rig.config.directory_of(spec.id), 2);
    let busy = supervisor.serve_again(spec.clone()).await;
    assert!(is_busy(&busy), "{busy:?}");
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Starting));
    let running = rig.host.state(spec.id).await.unwrap();
    assert!(matches!(running, HostState::Running), "{running:?}");
    let calls = rig.calls();
    assert!(
        !calls.iter().any(|call| call.starts_with("kill")),
        "{calls:?}"
    );
    let again = supervisor.serve_again(spec.clone()).await;
    assert!(
        matches!(
            again,
            Err(Error::Refused {
                why: Why::NotStopped,
                ..
            })
        ),
        "{again:?}"
    );
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Starting));
    assert_eq!(supervisor.serve(spec.clone()).await.unwrap(), device(7));
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Serving));
}

#[tokio::test]
async fn a_stop_that_finds_the_record_busy_keeps_its_good_flush_for_the_next_stop() {
    let rig = Rig::new();
    let (supervisor, spec) = serving(&rig).await;
    let directory = rig.config.directory_of(spec.id);
    let flushed = || {
        let record = RecordDir::open(&directory).unwrap().read(BOOT).unwrap();
        record.unwrap().flushed_at_stop
    };
    // The first change moves the record to stopping, the second marks it.
    lock_at_change(&supervisor, directory.clone(), 2);
    let refused = supervisor.stop(spec.id, StopMode::Clean).await;
    let told = refused.unwrap_err().to_string();
    assert!(told.contains("may still run; call stop again"), "{told}");
    assert!(ends(&rig).is_empty());
    assert!(!flushed());
    let stopped = supervisor
        .stop(spec.id, StopMode::Clean)
        .await
        .unwrap()
        .seen();
    assert_eq!(stopped.flush, LastFlush::NoneFailed);
    assert!(flushed());
}

#[tokio::test]
async fn a_good_flush_of_the_earlier_serve_does_not_count_after_a_serve_again() {
    let rig = Rig::new();
    let (supervisor, spec) = serving(&rig).await;
    // The first change moves the record to stopping, the second marks it.
    lock_at_change(&supervisor, rig.config.directory_of(spec.id), 2);
    let refused = supervisor.stop(spec.id, StopMode::Clean).await;
    assert!(refused.is_err(), "{refused:?}");
    *lock(&supervisor.inner.at_change) = None;
    supervisor.serve_again(spec.clone()).await.unwrap();
    let stopped = supervisor
        .stop(spec.id, StopMode::Forced)
        .await
        .unwrap()
        .seen();
    assert_eq!(stopped.flush, LastFlush::NotKnown);
    assert!(!rig.record(spec.id).unwrap().flushed_at_stop);
}

#[tokio::test]
async fn a_busy_record_at_a_verb_leaves_the_volume_as_it_was_and_a_repeat_succeeds() {
    let mut rig = Rig::new();
    rig.config.start_limit = SECOND;
    let (supervisor, _) = rig.start().await;
    let mut spec = rig.spec(1);
    spec.layers = vec![layer(5, None)];
    spec.write.parent = Some(spec.layers[0].id);
    supervisor.serve(spec.clone()).await.unwrap();
    let before = tree(&rig);
    lock_at_change(&supervisor, rig.config.directory_of(spec.id), 1);
    let key = || {
        let (holder, counter) = (&spec.holder, spec.bind_counter);
        supervisor.set_layer_key(spec.id, holder, counter, spec.layers[0].id, "a-key")
    };
    let refused = key().await;
    assert!(is_busy(&refused), "{refused:?}");
    assert_eq!(tree(&rig), before);
    assert_eq!(supervisor.endpoint(spec.id), Some(device(7)));
    key().await.unwrap();
}

#[tokio::test]
async fn a_busy_record_in_a_failed_start_does_not_lose_the_mark_of_rest() {
    // The second change moves the record to stopping, the third marks it.
    for nth in [2, 3] {
        let rig = Rig::new();
        let (supervisor, _) = rig.start().await;
        *lock(&rig.host.how) = How::Phantom;
        *lock(&rig.control.script) = Some([says(MgrPhase::Stopping, 7, 100)].into());
        let spec = rig.spec(1);
        lock_at_change(&supervisor, rig.config.directory_of(spec.id), nth);
        let refused = supervisor.serve(spec.clone()).await;
        assert!(matches!(refused, Err(Error::StartFailed { .. })), "{nth}");
        assert!(rig.record(spec.id).unwrap().at_rest, "{nth}");
    }
}

#[tokio::test]
async fn a_close_that_finds_the_record_busy_still_writes_the_failed_flush() {
    let rig = Rig::new();
    let (supervisor, spec) = serving(&rig).await;
    // Told in memory only: no mark of it is on the disk.
    supervisor.inner.note_flush_failed(spec.id, (7, 100));
    lock_at_change(&supervisor, rig.config.directory_of(spec.id), 1);
    supervisor.close().await.unwrap();
    let failed = Phase::Failed(FailReason::FlushFailed);
    assert_eq!(phase_of(&rig, spec.id), Some(failed));
}

#[tokio::test]
async fn a_stop_that_cannot_move_the_record_says_that_it_is_not_done() {
    let rig = Rig::new();
    let (supervisor, spec) = serving(&rig).await;
    lock_at_change(&supervisor, rig.config.directory_of(spec.id), 1);
    let refused = supervisor.stop(spec.id, StopMode::Forced).await;
    assert!(
        matches!(refused, Err(Error::StopNotDone { volume }) if volume == spec.id),
        "{refused:?}"
    );
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Serving));
    assert!(ends(&rig).is_empty());
    let _ = supervisor
        .stop(spec.id, StopMode::Forced)
        .await
        .unwrap()
        .seen();
}

/// A serving volume whose stop found the record locked at its first write.
async fn turned_away_stop(rig: &Rig) -> (Supervisor, VolumeSpec, Endpoint) {
    let (supervisor, spec) = serving(rig).await;
    let endpoint = supervisor.endpoint(spec.id).unwrap();
    lock_at_change(&supervisor, rig.config.directory_of(spec.id), 1);
    let refused = supervisor.stop(spec.id, StopMode::Forced).await;
    assert!(
        matches!(refused, Err(Error::StopNotDone { .. })),
        "{refused:?}"
    );
    assert_eq!(supervisor.endpoint(spec.id), None);
    rig.calls();
    (supervisor, spec, endpoint)
}

#[tokio::test]
async fn a_serve_after_a_turned_away_stop_gives_the_same_program_again() {
    let rig = Rig::new();
    let (supervisor, spec, endpoint) = turned_away_stop(&rig).await;
    let served = supervisor.serve(spec.clone()).await.unwrap();
    assert_eq!(served, endpoint);
    assert_eq!(supervisor.endpoint(spec.id), Some(endpoint));
    let calls = rig.calls();
    let starts = calls.iter().filter(|call| call.starts_with("start "));
    assert_eq!(starts.count(), 0, "{calls:?}");
}

#[tokio::test]
async fn a_stop_again_after_a_turned_away_stop_ends_the_program() {
    let rig = Rig::new();
    let (supervisor, spec, _) = turned_away_stop(&rig).await;
    let stopped = supervisor
        .stop(spec.id, StopMode::Forced)
        .await
        .unwrap()
        .seen();
    assert_eq!(stopped.device, DeviceEnd::Ended);
    assert_eq!(rig.calls(), ["health", KILL, "state", "end 7 100"]);
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Stopping));
}

#[tokio::test]
async fn a_program_that_stops_serving_while_its_device_opens_is_not_served() {
    let failed = || "a made-up reason".to_owned();
    let changes = [
        (MgrPhase::Stopping, StartFailure::MgrStopping),
        (
            MgrPhase::Failed(failed()),
            StartFailure::MgrFailed(failed()),
        ),
    ];
    for (phase, expected) in changes {
        let rig = Rig::new();
        let (supervisor, _) = rig.start().await;
        let script = [says(MgrPhase::Serving, 7, 100), says(phase, 7, 100)];
        *lock(&rig.control.script) = Some(script.into());
        let served = supervisor.serve(rig.spec(1)).await;
        assert!(
            matches!(&served, Err(Error::StartFailed { cause, .. }) if *cause == expected),
            "{served:?}"
        );
    }
}

#[tokio::test]
async fn a_rest_whose_mark_fails_after_the_write_leaves_no_endpoint() {
    let rig = Rig::new();
    let (supervisor, spec) = serving(&rig).await;
    let answer = Step::Rests(RestAnswer::Resting {
        write: spec.write.id,
    });
    // After the rest the program is asked whether a flush had failed.
    let word = says(MgrPhase::Serving, 7, 100);
    *lock(&rig.control.script) = Some(VecDeque::from([answer, word]));
    // Armed once the intent is written, so that the mark is what fails.
    let reached = Arc::new(Notify::new());
    *lock(&supervisor.inner.stop_at) =
        Some((crate::supervisor::Step::RestAsked, Arc::clone(&reached)));
    let (one, id) = (supervisor.clone(), spec.id);
    let rest = tokio::spawn(async move { one.rest(id, SECOND).await });
    reached.notified().await;
    fail_next_change(&supervisor);
    *lock(&supervisor.inner.stop_at) = None;
    supervisor.inner.go.notify_one();
    let rested = rest.await.unwrap();
    assert!(matches!(rested, Err(Error::Record { .. })), "{rested:?}");
    assert_eq!(supervisor.endpoint(spec.id), None);
    let again = supervisor.rest(spec.id, SECOND).await.unwrap();
    assert_eq!(again, Rested::AtRest);
    assert_eq!(supervisor.endpoint(spec.id), None);
}

#[tokio::test]
async fn a_stop_that_cannot_write_a_failed_flush_is_an_error_and_ends_nothing() {
    let rig = Rig::new();
    let (supervisor, spec) = serving(&rig).await;
    // Told in memory only: the record does not say it yet.
    supervisor.inner.note_flush_failed(spec.id, (7, 100));
    lock(&supervisor.inner.unwritable).insert(spec.id);
    let stopped = supervisor.stop(spec.id, StopMode::Forced).await;
    assert!(stopped.is_err(), "{stopped:?}");
    assert_eq!(phase_of(&rig, spec.id), Some(Phase::Serving));
    assert!(ends(&rig).is_empty());
    lock(&supervisor.inner.unwritable).remove(&spec.id);
    let _ = supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
    let failed = Phase::Failed(FailReason::FlushFailed);
    assert_eq!(phase_of(&rig, spec.id), Some(failed));
}

#[tokio::test]
async fn a_program_that_is_starting_again_when_its_device_opens_is_not_served() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let serving = says(MgrPhase::Serving, 7, 100);
    let starting = says(MgrPhase::Starting, 7, 100);
    *lock(&rig.control.script) = Some([serving, starting].into());
    let served = supervisor.serve(rig.spec(1)).await;
    let cause = StartFailure::NoAnswer {
        last: "the program starts".to_owned(),
    };
    assert!(
        matches!(&served, Err(Error::StartFailed { cause: told, .. }) if *told == cause),
        "{served:?}"
    );
}

/// The end of an old device that lands after the device was made again is
/// refused: it was sent for the old tag.
#[tokio::test]
async fn an_old_end_that_lands_late_ends_nothing_of_the_new_device() {
    let mut rig = Rig::new();
    rig.config.device_limit = 20 * MS;
    let spec = rig.spec(1);
    put(&rig, &spec, BOOT, 7, Phase::Starting);
    let (first, _) = rig.start().await;
    rig.devices.hold_end.store(true, SeqCst);
    assert_eq!(device_error(first.serve(spec.clone()).await), NO_ANSWER);
    let (next, _) = rig.start().await;
    next.serve(spec.clone()).await.unwrap();
    let tag = rig.record(spec.id).unwrap().owner_tag;
    assert_ne!(tag, 55);
    *lock(&rig.devices.tag) = Some(tag);
    rig.devices.release_end.notify_one();
    while lock(&rig.devices.late_ends).is_empty() {
        tokio::task::yield_now().await;
    }
    let late = lock(&rig.devices.late_ends).clone();
    assert!(matches!(late[..], [(55, Ended::NotOurs)]), "{late:?}");
    assert_eq!(next.endpoint(spec.id), Some(device(7)));
}

#[tokio::test]
async fn a_serve_without_a_serve_counter_is_refused_before_anything() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let mut spec = rig.spec(1);
    spec.serve_counter = 0;
    rig.calls();
    let served = supervisor.serve(spec.clone()).await;
    assert!(
        matches!(served, Err(Error::NoServeCounter { .. })),
        "{served:?}"
    );
    assert!(rig.calls().is_empty());
    assert!(rig.record(spec.id).is_none());
}

#[tokio::test(start_paused = true)]
async fn a_record_that_an_earlier_serve_wrote_is_synced_before_a_program_is_started() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    let start = |call: &String| call.starts_with("start ");
    // The first serve writes the record and the sync that follows fails. The
    // repeat finds the record there, and its own sync fails.
    for attempt in ["first", "repeat"] {
        supervisor.inner.fail_next_change.store(true, SeqCst);
        let served = supervisor.serve(spec.clone()).await;
        let calls = rig.calls();
        assert!(!calls.iter().any(start), "{attempt}: {calls:?}");
        assert!(
            matches!(served, Err(Error::Record { .. })),
            "{attempt}: {served:?}"
        );
        assert_eq!(rig.record(spec.id).unwrap().phase, Phase::Starting);
    }
    let log = Arc::clone(&rig.log);
    *lock(&supervisor.inner.at_change) = Some(Arc::new(move || {
        lock(&log).push("change".to_owned());
        Ok(())
    }));
    supervisor.serve(spec).await.unwrap();
    let calls = rig.calls();
    let started = calls.iter().position(start).unwrap();
    assert!(
        calls[..started].iter().any(|call| call == "change"),
        "{calls:?}"
    );
}

/// A stopped volume whose record lists layer 1, stored away only, and layer 2,
/// with a file of one byte on this host.
fn with_layers(rig: &Rig) -> VolumeSpec {
    let mut spec = rig.spec(1);
    spec.layers = vec![layer(1, Some("made-up-key")), layer(2, None)];
    spec.write.parent = Some(Uuid::from_u128(2));
    put(rig, &spec, BOOT, 7, Phase::Stopping);
    let file = rig.config.directory_of(spec.id).join("layer.data");
    std::fs::write(file, b"x").unwrap();
    spec
}

#[tokio::test]
async fn a_sealed_layer_answers_its_file_and_none_says_there_is_no_such_layer() {
    let rig = Rig::new();
    let spec = with_layers(&rig);
    let (supervisor, _) = rig.opened().await;
    let found = SealedLayer {
        path: rig.config.directory_of(spec.id).join("layer.data"),
        length: 1,
        digest: None,
    };
    let ask = async |volume, number| {
        let layer = Uuid::from_u128(number);
        supervisor.sealed_layer(volume, layer).await.unwrap()
    };
    assert_eq!(ask(spec.id, 2).await, Some(found.clone()));
    // Nothing is waited for while another call holds the volume.
    let gate = supervisor.inner.locks.gate(&spec.id);
    let held = gate.lock().await;
    assert_eq!(ask(spec.id, 2).await, Some(found));
    drop(held);
    assert_eq!(ask(spec.id, 3).await, None);
    assert_eq!(ask(spec.id, spec.write.id.as_u128()).await, None);
    assert_eq!(ask(Uuid::from_u128(9), 2).await, None);
    std::fs::create_dir(rig.config.directory_of(Uuid::from_u128(9))).unwrap();
    assert_eq!(ask(Uuid::from_u128(9), 2).await, None);
    supervisor.inner.unmarked().insert(spec.id);
    assert_eq!(ask(spec.id, 2).await, None);
    supervisor.inner.unmarked().clear();
    let directory = rig.config.directory_of(spec.id);
    let record = rig.record(spec.id).unwrap();
    let dir = RecordDir::open(&directory).unwrap();
    dir.mark_deleted(&record.identity()).unwrap();
    assert_eq!(ask(spec.id, 2).await, None);
}

#[tokio::test]
async fn a_volume_that_failed_answers_its_sealed_layers() {
    let rig = Rig::new();
    let spec = with_layers(&rig);
    let directory = rig.config.directory_of(spec.id);
    let record = rig.record(spec.id).unwrap();
    let dir = RecordDir::open(&directory).unwrap();
    let failed = Phase::Failed(FailReason::FlushFailed);
    dir.set_phase(&record.identity(), failed).unwrap();
    let (supervisor, _) = rig.opened().await;
    let found = supervisor.sealed_layer(spec.id, Uuid::from_u128(2)).await;
    assert_eq!(found.unwrap().unwrap().length, 1);
}

#[tokio::test]
async fn a_layer_that_cannot_be_said_is_an_error_and_never_none() {
    let rig = Rig::new();
    let spec = with_layers(&rig);
    let (supervisor, _) = rig.opened().await;
    let ask = async |number| {
        let layer = Uuid::from_u128(number);
        supervisor.sealed_layer(spec.id, layer).await
    };
    let stored = ask(1).await;
    assert!(
        matches!(stored, Err(ReadError::NotLocal { .. })),
        "{stored:?}"
    );
    let file = rig.config.directory_of(spec.id).join("layer.data");
    std::fs::write(&file, b"xy").unwrap();
    let long = ask(2).await;
    let length = matches!(
        long,
        Err(ReadError::Length {
            recorded: 1,
            found: 2,
            ..
        })
    );
    assert!(length, "{long:?}");
    std::fs::remove_file(&file).unwrap();
    let gone = ask(2).await;
    assert!(matches!(gone, Err(ReadError::File { .. })), "{gone:?}");
    // A symlink to a file of the right length is not followed.
    let other = rig.config.volumes_root.join("other");
    std::fs::write(&other, b"x").unwrap();
    std::os::unix::fs::symlink(&other, &file).unwrap();
    let link = ask(2).await;
    assert!(matches!(link, Err(ReadError::NotAFile { .. })), "{link:?}");
    std::fs::remove_file(&file).unwrap();
    std::fs::create_dir(&file).unwrap();
    let directory = ask(2).await;
    assert!(
        matches!(directory, Err(ReadError::NotAFile { .. })),
        "{directory:?}"
    );
    let record = rig.config.directory_of(spec.id).join(RECORD_FILE);
    std::fs::write(record, b"made-up bytes").unwrap();
    let damaged = ask(2).await;
    assert!(
        matches!(damaged, Err(ReadError::Record { .. })),
        "{damaged:?}"
    );
    let root = rig.config.volumes_root.clone();
    let away = root.with_extension("away");
    std::fs::rename(&root, &away).unwrap();
    let rootless = ask(2).await;
    assert!(matches!(rootless, Err(ReadError::Root(_))), "{rootless:?}");
    std::fs::rename(&away, &root).unwrap();
    supervisor.close().await.unwrap();
    let closed = ask(2).await;
    assert!(matches!(closed, Err(ReadError::Closed)), "{closed:?}");
}

#[tokio::test]
async fn a_sealed_layer_of_a_record_of_another_boot_is_an_error() {
    let rig = Rig::new();
    let mut spec = rig.spec(1);
    spec.layers = vec![layer(2, None)];
    spec.write.parent = Some(Uuid::from_u128(2));
    put(&rig, &spec, "boot-b", 7, Phase::Stopping);
    let (supervisor, _) = rig.opened().await;
    for number in [2, 3] {
        let layer = Uuid::from_u128(number);
        let asked = supervisor.sealed_layer(spec.id, layer).await;
        assert!(matches!(asked, Err(ReadError::Record { .. })), "{asked:?}");
    }
}

/// Every outcome of a stop, from all that a stop can see.
#[test]
fn a_stop_is_named_by_its_device_end_its_last_flush_and_how_the_program_ended() {
    let devices = [
        DeviceEnd::Ended,
        DeviceEnd::NotThere,
        DeviceEnd::NotOurs,
        DeviceEnd::NotInTime,
    ];
    let flushes = [
        LastFlush::NoneFailed,
        LastFlush::Failed,
        LastFlush::NotKnown,
    ];
    let mut rows = 0;
    for device in devices {
        for flush in flushes {
            for (clean_answered, killed) in
                [(false, false), (false, true), (true, false), (true, true)]
            {
                let stopped = Stopped {
                    clean_answered,
                    killed,
                    device,
                    flush,
                };
                // A program that was asked to end cleanly and had to be killed
                // may have had a flush fail that nobody heard of.
                let cut_short = clean_answered && killed;
                let want = if device == DeviceEnd::NotInTime {
                    StopOutcome::NotEnded(stopped)
                } else if flush == LastFlush::NoneFailed && device != DeviceEnd::NotOurs {
                    StopOutcome::Clean(stopped)
                } else if flush == LastFlush::Failed || (flush == LastFlush::NotKnown && cut_short)
                {
                    StopOutcome::NotClean(stopped)
                } else {
                    StopOutcome::NotKnown(stopped)
                };
                assert_eq!(StopOutcome::of(stopped), want, "{stopped:?}");
                rows += 1;
            }
        }
    }
    assert_eq!(rows, 48);
}
