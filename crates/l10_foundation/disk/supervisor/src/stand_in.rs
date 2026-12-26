//! Test fills: a stand-in for ublk-mgr on a real Unix socket, and fills of
//! the caller's traits. Nothing here makes a block device.

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::pending;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use crate::ForgetMode;
use async_trait::async_trait;
use pplx_space_disk_record::{
    FLUSH_FAILED_FILE, LOCK_FILE, PENDING_FILE, Phase, RECORD_FILE, Record, RecordDir, RecordError,
    WriteFile,
};
use tempfile::TempDir;
use tokio::net::UnixStream;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep};
use uuid::Uuid;

use crate::control::{
    Answer, BlockNumber, Control, ControlError, ControlHandler, Health, MgrPhase, Request,
    RestAnswer, SealGoOn, SealGoingOn, SealHeld, SealHold, SealRefusal, SealSwitch, SealSwitched,
    ServeOptions, SocketControl, bind_control, serve_control,
};
use crate::{
    Config, DeviceSync, Devices, Ended, Endpoint, Error, FileHeader, FillError, HeldDevice, Host,
    HostState, MgrSpec, Mismatch, OpenReport, OwnerTags, Parts, SealUndo, Supervisor, UndoError,
    VolumeSpec,
};

pub(crate) const BOOT: &str = "boot-a";
pub(crate) const ABSENT: &str = "the write data file is absent";

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The user of the test process.
pub(crate) fn own_uid() -> u32 {
    let (stream, _) = UnixStream::pair().unwrap();
    stream.peer_cred().unwrap().uid()
}

/// The calls that the fills saw, in their order.
pub(crate) type Log = Arc<Mutex<Vec<String>>>;

/// The stand-in's side of the control socket.
pub(crate) struct StandIn {
    /// What it says of itself; a test changes it.
    pub(crate) health: Mutex<Health>,
    serving_at: Instant,
    hang: bool,
    /// How many of the next switches do their work and answer nothing.
    pub(crate) lost_switches: AtomicU64,
    /// Whether the answer to a hold says nothing of writes.
    pub(crate) silent_on_writes: AtomicBool,
    /// The write file and its state, under one lock: the check for a rest
    /// and the rest are one act.
    written: Mutex<Written>,
}

struct Written {
    /// The write file; `None` for a program that was started with no record.
    write: Option<Uuid>,
    /// Whether that file took a write.
    took_write: bool,
    /// Whether the program is at rest.
    resting: bool,
    /// The data and index files of the write file.
    files: Option<(PathBuf, PathBuf)>,
    /// The seal that no go-on has ended.
    seal: Option<Seal>,
    /// The seal IDs that a go-on closed.
    closed: HashSet<Uuid>,
    /// What the next switch answers in place of sealing.
    refuse_switch: Option<SealRefusal>,
}

/// A seal in progress, with the first answer of each request.
struct Seal {
    held: SealHeld,
    switched: Option<(WriteFile, Result<SealSwitched, SealRefusal>)>,
}

/// The volume size that every stand-in says.
pub(crate) const VIRTUAL_SIZE: u64 = 1 << 30;

impl StandIn {
    /// A write of a guest: the stand-in has no device, so a test makes it
    /// here. `false` means that it is refused.
    pub(crate) fn guest_write(&self) -> bool {
        let mut written = lock(&self.written);
        let taken = !written.resting && written.seal.is_none();
        written.took_write |= taken;
        taken
    }

    /// What the health says of writes from here on. A new program says
    /// nothing.
    pub(crate) fn says_took_write(&self, word: Option<bool>) {
        lock(&self.health).took_write = word;
    }

    /// A seal: the program goes on with an empty write file.
    pub(crate) fn sealed(&self, write: Uuid) {
        let mut written = lock(&self.written);
        written.write = Some(write);
        written.took_write = false;
    }

    /// The next switch fails with `refusal`.
    pub(crate) fn refuse_switch(&self, refusal: SealRefusal) {
        lock(&self.written).refuse_switch = Some(refusal);
    }

    fn seal_hold(&self, ask: SealHold) -> Result<SealHeld, SealRefusal> {
        let mut written = lock(&self.written);
        if written.closed.contains(&ask.seal) {
            return Err(SealRefusal::NotHeld);
        }
        if let Some(seal) = &written.seal {
            let same = seal.held.seal == ask.seal && seal.held.write == ask.write;
            return same.then_some(seal.held).ok_or(SealRefusal::OtherFile);
        }
        if written.write != Some(ask.write) {
            return Err(SealRefusal::OtherFile);
        }
        let (data, index) = written.files.as_ref().ok_or(SealRefusal::OtherFile)?;
        let length = |file: &PathBuf| std::fs::metadata(file).map_or(0, |found| found.len());
        let held = SealHeld {
            seal: ask.seal,
            write: ask.write,
            length: length(data),
            index_length: length(index),
            virtual_size: VIRTUAL_SIZE,
            took_write: (!self
                .silent_on_writes
                .load(std::sync::atomic::Ordering::SeqCst))
            .then_some(written.took_write),
        };
        written.seal = Some(Seal {
            held,
            switched: None,
        });
        Ok(held)
    }

    fn seal_switch(&self, ask: SealSwitch) -> Result<SealSwitched, SealRefusal> {
        let mut written = lock(&self.written);
        let written = &mut *written;
        let seal = written.seal.as_mut();
        let seal = seal.filter(|seal| seal.held.seal == ask.seal);
        let seal = seal.ok_or(SealRefusal::NotHeld)?;
        if seal.held.write != ask.write {
            return Err(SealRefusal::OtherFile);
        }
        if let Some((coming, answer)) = &seal.switched {
            return if *coming == ask.coming {
                *answer
            } else {
                Err(SealRefusal::OtherFile)
            };
        }
        let answer = match written.refuse_switch.take() {
            Some(refusal) => Err(refusal),
            None => {
                let (data, _) = written.files.as_ref().ok_or(SealRefusal::OtherFile)?;
                let length = made_up_seal(data, &ask.coming).map_err(|_| SealRefusal::Failed)?;
                Ok(SealSwitched {
                    seal: ask.seal,
                    write: ask.write,
                    coming: ask.coming.id,
                    length,
                })
            }
        };
        seal.switched = Some((ask.coming, answer));
        answer
    }

    fn seal_go_on(&self, ask: SealGoOn) -> Result<SealGoingOn, SealRefusal> {
        let mut written = lock(&self.written);
        let held = written.seal.take_if(|seal| seal.held.seal == ask.seal);
        let Some(seal) = held else {
            written.closed.insert(ask.seal);
            return Ok(SealGoingOn {
                seal: ask.seal,
                write: ask.write,
                current: written.write.ok_or(SealRefusal::NotHeld)?,
            });
        };
        let refused = if seal.held.write != ask.write {
            Some(SealRefusal::OtherFile)
        } else if matches!(seal.switched, Some((_, Err(SealRefusal::Failed)))) {
            Some(SealRefusal::Failed)
        } else {
            None
        };
        if let Some(refusal) = refused {
            written.seal = Some(seal);
            return Err(refusal);
        }
        let mut current = ask.write;
        if let Some((coming, Ok(_))) = seal.switched {
            current = coming.id;
            written.write = Some(coming.id);
            written.took_write = false;
            if let Some((data, index)) = &mut written.files {
                *data = data.with_file_name(coming.data);
                *index = index.with_file_name(coming.index);
            }
        }
        written.closed.insert(ask.seal);
        Ok(SealGoingOn {
            seal: ask.seal,
            write: ask.write,
            current,
        })
    }

    fn rest(&self) -> Answer {
        let mut written = lock(&self.written);
        match written.write {
            Some(write) if !written.took_write => {
                written.resting = true;
                Answer::Resting { write }
            }
            _ => Answer::HoldsWrites,
        }
    }
}

/// Appends a made-up seal to `data`, syncs it and makes the files to come.
/// It answers the length of the sealed file.
fn made_up_seal(data: &Path, coming: &WriteFile) -> std::io::Result<u64> {
    let mut sealed = std::fs::OpenOptions::new().append(true).open(data)?;
    sealed.write_all(b"a made-up seal")?;
    sealed.sync_all()?;
    for name in [&coming.data, &coming.index] {
        std::fs::write(data.with_file_name(name), b"")?;
    }
    Ok(sealed.metadata()?.len())
}

#[async_trait]
impl ControlHandler for StandIn {
    async fn handle(&self, request: Request) -> Answer {
        if self.hang {
            pending::<()>().await;
        }
        match request {
            Request::Stop => Answer::Stopped,
            Request::Rest => self.rest(),
            Request::SealHold(ask) => self
                .seal_hold(ask)
                .map_or_else(Answer::SealRefused, Answer::SealHeld),
            Request::SealSwitch(ask) => {
                let answer = self.seal_switch(ask);
                if self.lost_switches.load(Ordering::SeqCst) > 0 {
                    self.lost_switches.fetch_sub(1, Ordering::SeqCst);
                    pending::<()>().await;
                }
                answer.map_or_else(Answer::SealRefused, Answer::SealSwitched)
            }
            Request::SealGoOn(ask) => self
                .seal_go_on(ask)
                .map_or_else(Answer::SealRefused, Answer::SealGoingOn),
            Request::Health => {
                let mut health = lock(&self.health).clone();
                if health.phase == MgrPhase::Serving && Instant::now() < self.serving_at {
                    health.phase = MgrPhase::Starting;
                }
                Answer::Health(health)
            }
        }
    }
}

/// How the next program that the host starts behaves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum How {
    /// The stand-in serves.
    Good,
    /// The start is `Ok` and no program runs.
    Never,
    /// The socket comes after this time, and the serving after it again.
    Late(Duration),
    /// The stand-in answers with another owner tag.
    WrongTag,
    /// The stand-in answers with another device ID.
    WrongDevice,
    /// The stand-in takes a request and never answers.
    Hang,
    /// The start is an error.
    FailStart,
    /// A program runs and has no socket; the test's control answers.
    Phantom,
}

struct Program {
    task: Option<JoinHandle<()>>,
    stand_in: Arc<StandIn>,
}

/// The test fill of [`Host`]: each program is a task of the test.
pub(crate) struct TestHost {
    log: Log,
    volumes_root: PathBuf,
    uid: u32,
    programs: Mutex<HashMap<Uuid, Program>>,
    pub(crate) how: Mutex<How>,
    /// The block device that the stand-in names in its health.
    pub(crate) block: Mutex<Option<BlockNumber>>,
    /// A stop without a kill never ends.
    pub(crate) stuck: AtomicBool,
    /// A kill is `Ok` and the program stays.
    pub(crate) unkillable: AtomicBool,
    /// Every stop and every "does it run" is an error: the host does not know.
    pub(crate) unknown: AtomicBool,
    /// A kill is an error.
    pub(crate) fail_kill: AtomicBool,
    /// A kill never returns.
    pub(crate) hang_kill: AtomicBool,
    /// The host's answer to "does it run" is an error.
    pub(crate) fail_state: AtomicBool,
    /// The host never says whether a program runs.
    pub(crate) mute: AtomicBool,
    /// A start waits for `release` before it does anything.
    pub(crate) held: AtomicBool,
    /// The answer to "does it run" waits for `release`.
    pub(crate) hold_state: AtomicBool,
    pub(crate) release: Notify,
    /// The supervisor whose endpoint a stop looks at.
    pub(crate) watch: Mutex<Option<Supervisor>>,
    /// The spec of the last start.
    pub(crate) last: Mutex<Option<MgrSpec>>,
    /// Run at each call that asks a program to end.
    pub(crate) at_end: Mutex<Option<Probe>>,
}

impl TestHost {
    /// The volume's program says another owner tag from here on.
    pub(crate) fn change_tag(&self, volume: Uuid) {
        if let Some(program) = lock(&self.programs).get(&volume) {
            lock(&program.stand_in.health).owner_tag += 1;
        }
    }

    fn phase(&self, volume: Uuid) -> Option<Phase> {
        let dir = RecordDir::open(&self.volumes_root.join(volume.to_string())).ok()?;
        Some(dir.read(BOOT).ok()??.phase)
    }

    fn running(&self, volume: Uuid) -> bool {
        let programs = lock(&self.programs);
        let task = programs.get(&volume).map(|program| program.task.as_ref());
        task.is_some_and(|task| task.is_none_or(|task| !task.is_finished()))
    }

    /// The stand-in of a volume's program.
    pub(crate) fn stand_in(&self, volume: Uuid) -> Arc<StandIn> {
        Arc::clone(&lock(&self.programs).get(&volume).unwrap().stand_in)
    }

    /// The program dies: nothing answers at its socket, and the socket's
    /// file stays.
    pub(crate) fn die(&self, volume: Uuid) {
        if let Some(task) = lock(&self.programs)
            .remove(&volume)
            .and_then(|program| program.task)
        {
            task.abort();
        }
    }
}

/// The stand-in for ublk-mgr. It opens the write data file of the record,
/// as the program does, and serves the control socket.
async fn program(spec: MgrSpec, stand_in: Arc<StandIn>, wait: Duration, uid: u32) {
    sleep(wait).await;
    let listener = bind_control(&spec.socket).unwrap();
    serve_control(listener, stand_in, ServeOptions::new(uid))
        .await
        .unwrap();
}

#[async_trait]
impl Host for TestHost {
    async fn start(&self, spec: &MgrSpec) -> Result<(), FillError> {
        let phase = self.phase(spec.volume);
        lock(&self.log).push(format!(
            "start {} {} {phase:?}",
            spec.device_id, spec.owner_tag
        ));
        *lock(&self.last) = Some(spec.clone());
        if self.held.load(Ordering::SeqCst) {
            self.release.notified().await;
        }
        let how = *lock(&self.how);
        match how {
            How::FailStart => return Err("a made-up failure of the start".into()),
            How::Never => return Ok(()),
            _ if self.running(spec.volume) => return Ok(()),
            _ => {}
        }
        let record = RecordDir::open(&spec.directory)?.read(&spec.boot_id)?;
        let write = record.as_ref().map(|record| record.write.id);
        let files = record.map(|record| {
            let at = |name| spec.directory.join(name);
            (at(record.write.data), at(record.write.index))
        });
        let data = files.as_ref().map(|(data, _)| data.clone());
        let wait = if let How::Late(wait) = how {
            wait
        } else {
            Duration::ZERO
        };
        let stand_in = Arc::new(StandIn {
            health: Mutex::new(Health {
                phase: match data.map(std::fs::File::open) {
                    Some(Ok(_)) => MgrPhase::Serving,
                    _ => MgrPhase::Failed(ABSENT.to_owned()),
                },
                device_id: spec.device_id + u32::from(how == How::WrongDevice),
                owner_tag: spec.owner_tag + u64::from(how == How::WrongTag),
                oldest_request_age_ms: None,
                block: *lock(&self.block),
                mappings: None,
                flush_failed: Some(false),
                took_write: None,
            }),
            serving_at: Instant::now() + wait * 2,
            hang: how == How::Hang,
            lost_switches: AtomicU64::new(0),
            silent_on_writes: AtomicBool::default(),
            written: Mutex::new(Written {
                write,
                took_write: false,
                resting: false,
                files,
                seal: None,
                closed: HashSet::new(),
                refuse_switch: None,
            }),
        });
        let task = (how != How::Phantom)
            .then(|| tokio::spawn(program(spec.clone(), Arc::clone(&stand_in), wait, self.uid)));
        lock(&self.programs).insert(spec.volume, Program { task, stand_in });
        Ok(())
    }

    async fn stop(&self, volume: Uuid, kill: bool) -> Result<(), FillError> {
        let phase = self.phase(volume);
        let watch = lock(&self.watch).clone();
        let endpoint = watch.is_some_and(|supervisor| supervisor.endpoint(volume).is_some());
        lock(&self.log).push(format!("stop kill={kill} {phase:?} endpoint={endpoint}"));
        let probe = lock(&self.at_end).clone();
        if let Some(probe) = probe {
            probe();
        }
        if self.unknown.load(Ordering::SeqCst) {
            return Err("not known".into());
        }
        if !kill {
            if self.stuck.load(Ordering::SeqCst) {
                pending::<()>().await;
            }
            let phantom = |program: &Program| program.task.is_none();
            if lock(&self.programs).get(&volume).is_some_and(phantom) {
                self.die(volume);
            }
            // A program ends by itself after it answered a stop.
            while self.running(volume) {
                sleep(Duration::from_millis(2)).await;
            }
        } else if self.hang_kill.load(Ordering::SeqCst) {
            pending::<()>().await;
        } else if self.fail_kill.load(Ordering::SeqCst) {
            return Err("a made-up failure of the kill".into());
        } else if !self.unkillable.load(Ordering::SeqCst) {
            self.die(volume);
        }
        Ok(())
    }

    async fn state(&self, volume: Uuid) -> Result<HostState, FillError> {
        lock(&self.log).push("state".to_owned());
        if self.hold_state.load(Ordering::SeqCst) {
            self.release.notified().await;
        }
        if self.mute.load(Ordering::SeqCst) {
            pending::<()>().await;
        }
        if self.unknown.load(Ordering::SeqCst) {
            return Err("not known".into());
        }
        if self.fail_state.load(Ordering::SeqCst) {
            return Err("a made-up failure".into());
        }
        let running = self.running(volume);
        Ok(if running {
            HostState::Running
        } else {
            HostState::Gone
        })
    }
}

/// The endpoint that the test fill of [`Devices`] names for a device ID.
pub(crate) fn device(device_id: u32) -> Endpoint {
    Endpoint {
        path: format!("/dev/made-up{device_id}").into(),
        major: 250,
        minor: device_id,
    }
}

/// The test fill of [`Devices`]. It opens and ends nothing.
pub(crate) struct TestDevices {
    /// The tag of the device when it is another's.
    pub(crate) tag: Mutex<Option<u64>>,
    /// An end finds no device.
    pub(crate) not_there: AtomicBool,
    /// An end is an error.
    pub(crate) fail_end: AtomicBool,
    /// An end never returns.
    pub(crate) hang_end: AtomicBool,
    /// An end waits for `release_end`, and its answer is then kept.
    pub(crate) hold_end: AtomicBool,
    pub(crate) release_end: Notify,
    pub(crate) late_ends: Mutex<Vec<(u64, Ended)>>,
    /// What an end answers, for a device that it cannot say is gone.
    pub(crate) unended: Mutex<Option<Ended>>,
    /// Run while a device is ended.
    pub(crate) at_end: Mutex<Option<Probe>>,
    log: Log,
    pub(crate) fail: AtomicBool,
    pub(crate) hang: AtomicBool,
    /// Each device ID is named with another minor number.
    pub(crate) renumber: AtomicBool,
    /// A directory to move away, and where to, when a device is named.
    pub(crate) moves: Mutex<Option<(PathBuf, PathBuf)>>,
    /// The IDs whose device was ended: none that had another's tag.
    pub(crate) ended: Mutex<Vec<u32>>,
}

#[async_trait]
impl Devices for TestDevices {
    async fn number(&self, device_id: u32) -> Result<Endpoint, FillError> {
        lock(&self.log).push("number".to_owned());
        if let Some((from, to)) = lock(&self.moves).take() {
            std::fs::rename(from, to)?;
        }
        if self.hang.load(Ordering::SeqCst) {
            pending::<()>().await;
        }
        if self.fail.load(Ordering::SeqCst) {
            return Err("a made-up failure of the device".into());
        }
        let mut endpoint = device(device_id);
        endpoint.minor += u32::from(self.renumber.load(Ordering::SeqCst));
        Ok(endpoint)
    }

    async fn end(&self, device_id: u32, owner_tag: u64) -> Result<Ended, FillError> {
        lock(&self.log).push(format!("end {device_id} {owner_tag}"));
        let probe = lock(&self.at_end).clone();
        if let Some(probe) = probe {
            probe();
        }
        if self.hang_end.load(Ordering::SeqCst) {
            self.release_end.notified().await;
        }
        if self.hold_end.swap(false, Ordering::SeqCst) {
            self.release_end.notified().await;
            let other = lock(&self.tag).is_some_and(|tag| tag != owner_tag);
            let answer = if other { Ended::NotOurs } else { Ended::Ended };
            lock(&self.late_ends).push((owner_tag, answer));
            return Ok(answer);
        }
        if self.hold_end.swap(false, Ordering::SeqCst) {
            self.release_end.notified().await;
            let other = lock(&self.tag).is_some_and(|tag| tag != owner_tag);
            let answer = if other { Ended::NotOurs } else { Ended::Ended };
            lock(&self.late_ends).push((owner_tag, answer));
            return Ok(answer);
        }
        if self.fail_end.load(Ordering::SeqCst) {
            return Err("a made-up failure of the end".into());
        }
        if let Some(answer) = *lock(&self.unended) {
            return Ok(answer);
        }
        if lock(&self.tag).is_some_and(|tag| tag != owner_tag) {
            return Ok(Ended::NotOurs);
        }
        if self.not_there.load(Ordering::SeqCst) {
            return Ok(Ended::NotThere);
        }
        lock(&self.ended).push(device_id);
        Ok(Ended::Ended)
    }
}

/// What a test runs while a fill is called.
pub(crate) type Probe = Arc<dyn Fn() + Send + Sync>;

/// What the devices of [`TestSync`] do, and what they saw.
#[derive(Default)]
pub(crate) struct Syncs {
    /// Run while a device is opened.
    pub(crate) at_open: Mutex<Option<Probe>>,
    /// The open is an error.
    pub(crate) fail_open: AtomicBool,
    /// A sync is an error.
    pub(crate) fail: AtomicBool,
    /// A sync waits for `release`.
    pub(crate) held: AtomicBool,
    pub(crate) release: Notify,
    /// A close does not return for longer than any test waits.
    pub(crate) hang_close: AtomicBool,
    pub(crate) opened: AtomicU64,
    /// The syncs that began.
    pub(crate) asked: AtomicU64,
    /// The closes that began.
    pub(crate) closed: AtomicU64,
}

impl Syncs {
    /// Waits in real time, so that it holds under a paused clock too, until
    /// `count` reaches `want`. `false` after ten seconds.
    pub(crate) fn reaches(count: &AtomicU64, want: u64) -> bool {
        let begin = std::time::Instant::now();
        while count.load(Ordering::SeqCst) < want {
            if begin.elapsed() > Duration::from_secs(10) {
                return false;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        true
    }
}

/// The test fill of [`DeviceSync`]. It opens nothing.
pub(crate) struct TestSync {
    log: Log,
    pub(crate) syncs: Arc<Syncs>,
}

struct TestDevice {
    log: Log,
    syncs: Arc<Syncs>,
}

#[async_trait]
impl DeviceSync for TestSync {
    async fn open(&self, _endpoint: &Endpoint) -> Result<Arc<dyn HeldDevice>, FillError> {
        if self.syncs.fail_open.load(Ordering::SeqCst) {
            return Err("a made-up failure of the open".into());
        }
        let probe = lock(&self.syncs.at_open).clone();
        if let Some(probe) = probe {
            probe();
        }
        self.syncs.opened.fetch_add(1, Ordering::SeqCst);
        Ok(Arc::new(TestDevice {
            log: Arc::clone(&self.log),
            syncs: Arc::clone(&self.syncs),
        }))
    }
}

#[async_trait]
impl HeldDevice for TestDevice {
    async fn sync(&self) -> std::io::Result<()> {
        lock(&self.log).push("sync".to_owned());
        self.syncs.asked.fetch_add(1, Ordering::SeqCst);
        if self.syncs.held.load(Ordering::SeqCst) {
            self.syncs.release.notified().await;
        }
        if self.syncs.fail.load(Ordering::SeqCst) {
            return Err(std::io::Error::other("a made-up failure of the sync"));
        }
        Ok(())
    }
}

impl Drop for TestDevice {
    fn drop(&mut self) {
        self.syncs.closed.fetch_add(1, Ordering::SeqCst);
        if self.syncs.hang_close.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_secs(30));
        }
    }
}

/// The test fill of [`OwnerTags`]: 100, 101 and so on.
pub(crate) struct Tags {
    pub(crate) given: AtomicU64,
    /// Set by a test: the next call gives no tag.
    pub(crate) fail_once: AtomicBool,
}

impl OwnerTags for Tags {
    fn next(&self) -> Result<u64, FillError> {
        if self.fail_once.swap(false, Ordering::SeqCst) {
            return Err("a test gave no tag".into());
        }
        Ok(self.given.fetch_add(1, Ordering::SeqCst))
    }
}

/// One step of a scripted control.
pub(crate) enum Step {
    Says(Health),
    Rests(RestAnswer),
    Fails,
    Hangs,
}

/// The test fill of [`Control`]. With no script it calls the socket. With
/// one it answers the steps in their order and hangs after the last.
pub(crate) struct TestControl {
    log: Log,
    started: Instant,
    pub(crate) script: Mutex<Option<VecDeque<Step>>>,
    /// What runs while the program is asked for its health.
    pub(crate) at_health: Mutex<Option<Probe>>,
    /// When each call came, from the rig's start, and the limit it got.
    pub(crate) calls: Mutex<Vec<(Duration, Duration)>>,
}

impl TestControl {
    fn note(&self, verb: &str, limit: Duration) -> Option<Step> {
        lock(&self.log).push(verb.to_owned());
        lock(&self.calls).push((self.started.elapsed(), limit));
        let mut script = lock(&self.script);
        Some(script.as_mut()?.pop_front().unwrap_or(Step::Hangs))
    }
}

#[async_trait]
impl Control for TestControl {
    async fn health(&self, socket: &Path, limit: Duration) -> Result<Health, ControlError> {
        let step = self.note("health", limit);
        let probe = lock(&self.at_health).clone();
        if let Some(probe) = probe {
            probe();
        }
        match step {
            None => SocketControl.health(socket, limit).await,
            Some(Step::Says(health)) => Ok(health),
            Some(Step::Rests(_) | Step::Fails) => Err(ControlError::Closed),
            Some(Step::Hangs) => pending().await,
        }
    }

    async fn stop(&self, socket: &Path, limit: Duration) -> Result<(), ControlError> {
        match self.note("stop", limit) {
            None => SocketControl.stop(socket, limit).await,
            Some(Step::Says(_) | Step::Rests(_)) => Ok(()),
            Some(Step::Fails) => Err(ControlError::Closed),
            Some(Step::Hangs) => pending().await,
        }
    }

    async fn rest(&self, socket: &Path, limit: Duration) -> Result<RestAnswer, ControlError> {
        match self.note("rest", limit) {
            None => SocketControl.rest(socket, limit).await,
            Some(Step::Rests(answer)) => Ok(answer),
            Some(Step::Says(_) | Step::Fails) => Err(ControlError::Closed),
            Some(Step::Hangs) => pending().await,
        }
    }

    async fn seal_hold(
        &self,
        socket: &Path,
        ask: SealHold,
        limit: Duration,
    ) -> Result<Result<SealHeld, SealRefusal>, ControlError> {
        match self.note("seal_hold", limit) {
            None => SocketControl.seal_hold(socket, ask, limit).await,
            Some(Step::Hangs) => pending().await,
            Some(_) => Err(ControlError::Closed),
        }
    }

    async fn seal_switch(
        &self,
        socket: &Path,
        ask: SealSwitch,
        limit: Duration,
    ) -> Result<Result<SealSwitched, SealRefusal>, ControlError> {
        match self.note("seal_switch", limit) {
            None => SocketControl.seal_switch(socket, ask, limit).await,
            Some(Step::Hangs) => pending().await,
            Some(_) => Err(ControlError::Closed),
        }
    }

    async fn seal_go_on(
        &self,
        socket: &Path,
        ask: SealGoOn,
        limit: Duration,
    ) -> Result<Result<SealGoingOn, SealRefusal>, ControlError> {
        match self.note("seal_go_on", limit) {
            None => SocketControl.seal_go_on(socket, ask, limit).await,
            Some(Step::Hangs) => pending().await,
            Some(_) => Err(ControlError::Closed),
        }
    }
}

/// What a scripted control says for the device `device_id` with `tag`.
pub(crate) fn says(phase: MgrPhase, device_id: u32, owner_tag: u64) -> Step {
    Step::Says(Health {
        phase,
        device_id,
        owner_tag,
        oldest_request_age_ms: None,
        block: None,
        mappings: None,
        flush_failed: Some(false),
        took_write: None,
    })
}

/// The test fill of [`SealUndo`], on the stand-in's made-up files: a seal
/// only appends to the data file, and a coming file is empty.
#[derive(Default)]
pub(crate) struct TestUndo {
    /// The header of a write file says another size.
    pub(crate) other_size: AtomicBool,
    /// The call that answers passing errors, by its name, and how many more.
    pub(crate) passing: Mutex<Option<(&'static str, u64)>>,
    /// How many such errors it answered.
    pub(crate) passed: AtomicU64,
}

impl TestUndo {
    fn fail_passing(&self, call: &str) -> Result<(), UndoError> {
        match &mut *lock(&self.passing) {
            Some((name, left)) if *name == call && *left > 0 => *left -= 1,
            _ => return Ok(()),
        }
        self.passed.fetch_add(1, Ordering::SeqCst);
        Err(std::io::Error::other("a made-up I/O error").into())
    }
}

fn length(file: &Path) -> u64 {
    std::fs::metadata(file).map_or(0, |found| found.len())
}

#[async_trait]
impl SealUndo for TestUndo {
    async fn holds_no_data(&self, data: &Path, index: &Path) -> Result<bool, UndoError> {
        self.fail_passing("look")?;
        Ok(length(data) == 0 && length(index) == 0)
    }

    async fn undo_unfinished_seal(
        &self,
        data: &Path,
        index: Option<&Path>,
        data_len: u64,
        index_len: u64,
    ) -> Result<bool, UndoError> {
        self.fail_passing("cut")?;
        let name = if !data.exists() {
            Some(Mismatch::FileMissing)
        } else if index.map_or(0, length) != index_len {
            Some(Mismatch::IndexLength)
        } else {
            (length(data) < data_len).then_some(Mismatch::ShorterData)
        };
        if let Some(name) = name {
            return Err(UndoError::Refused { name });
        }
        let cut = length(data) > data_len;
        if cut {
            let file = std::fs::OpenOptions::new().write(true).open(data)?;
            file.set_len(data_len)?;
        }
        Ok(cut)
    }

    /// The write file of the volume in `<root>/<volume>/`, as [`Rig::bare`]
    /// numbers it.
    async fn header(&self, data: &Path, _: &Path) -> Result<FileHeader, UndoError> {
        self.fail_passing("header")?;
        let volume = data.parent().and_then(Path::file_name);
        let volume = volume.and_then(|name| name.to_str()).unwrap();
        let other = u64::from(self.other_size.load(Ordering::SeqCst));
        Ok(FileHeader {
            id: Uuid::from_u128(Uuid::parse_str(volume).unwrap().as_u128() + 1000),
            virtual_size: VIRTUAL_SIZE + other,
        })
    }
}

/// A volumes root and a run root in a temp directory, with the fills.
pub(crate) struct Rig {
    pub(crate) temp: TempDir,
    pub(crate) config: Config,
    pub(crate) log: Log,
    pub(crate) host: Arc<TestHost>,
    pub(crate) control: Arc<TestControl>,
    pub(crate) devices: Arc<TestDevices>,
    pub(crate) tags: Arc<Tags>,
    pub(crate) sync: Arc<TestSync>,
    pub(crate) undo: Arc<TestUndo>,
}

impl Rig {
    /// Device IDs 7, 8 and 9. The limits are long: a test that waits for
    /// one sets it short.
    pub(crate) fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let (volumes, run) = (temp.path().join("volumes"), temp.path().join("run"));
        std::fs::create_dir(&volumes).unwrap();
        std::fs::create_dir(&run).unwrap();
        let ids = (7, 3);
        let mut config = Config::new(
            volumes.clone(),
            run,
            BOOT.to_owned(),
            ids.0,
            ids.1,
            Duration::MAX,
        );
        config.health_pause = Duration::from_millis(5);
        let log = Log::default();
        let host = TestHost {
            log: Arc::clone(&log),
            volumes_root: volumes,
            uid: own_uid(),
            programs: Mutex::default(),
            how: Mutex::new(How::Good),
            block: Mutex::default(),
            stuck: AtomicBool::default(),
            unkillable: AtomicBool::default(),
            unknown: AtomicBool::default(),
            fail_kill: AtomicBool::default(),
            hang_kill: AtomicBool::default(),
            fail_state: AtomicBool::default(),
            mute: AtomicBool::default(),
            held: AtomicBool::default(),
            hold_state: AtomicBool::default(),
            release: Notify::new(),
            watch: Mutex::default(),
            last: Mutex::default(),
            at_end: Mutex::default(),
        };
        let control = TestControl {
            log: Arc::clone(&log),
            started: Instant::now(),
            script: Mutex::default(),
            at_health: Mutex::default(),
            calls: Mutex::default(),
        };
        let devices = TestDevices {
            hold_end: AtomicBool::default(),
            release_end: Notify::new(),
            late_ends: Mutex::default(),
            tag: Mutex::default(),
            not_there: AtomicBool::default(),
            fail_end: AtomicBool::default(),
            hang_end: AtomicBool::default(),
            unended: Mutex::default(),
            ended: Mutex::default(),
            at_end: Mutex::default(),
            log: Arc::clone(&log),
            fail: AtomicBool::default(),
            hang: AtomicBool::default(),
            renumber: AtomicBool::default(),
            moves: Mutex::default(),
        };
        let sync = TestSync {
            log: Arc::clone(&log),
            syncs: Arc::default(),
        };
        Self {
            temp,
            config,
            log,
            host: Arc::new(host),
            control: Arc::new(control),
            devices: Arc::new(devices),
            tags: Arc::new(Tags {
                given: AtomicU64::new(100),
                fail_once: AtomicBool::default(),
            }),
            sync: Arc::new(sync),
            undo: Arc::default(),
        }
    }

    /// Opens a supervisor on the rig's roots and fills.
    pub(crate) async fn try_start(&self) -> Result<(Supervisor, OpenReport), Error> {
        let parts = Parts {
            host: self.host.clone(),
            control: self.control.clone(),
            devices: self.devices.clone(),
            tags: self.tags.clone(),
            sync: self.sync.clone(),
            undo: self.undo.clone(),
        };
        Supervisor::open(self.config.clone(), parts).await
    }

    /// Opens a supervisor that must open, and starts it.
    pub(crate) async fn start(&self) -> (Supervisor, OpenReport) {
        let (supervisor, report) = self.opened().await;
        supervisor.start().await.unwrap();
        (supervisor, report)
    }

    /// Opens a supervisor that must open, and does not start it.
    pub(crate) async fn opened(&self) -> (Supervisor, OpenReport) {
        let (supervisor, report) = self.try_start().await.unwrap();
        *lock(&self.host.watch) = Some(supervisor.clone());
        (supervisor, report)
    }

    /// The spec of volume `number`, with no layer.
    pub(crate) fn bare(number: u128) -> VolumeSpec {
        VolumeSpec {
            id: Uuid::from_u128(number),
            holder: "holder-a".to_owned(),
            bind_counter: 1,
            list_version: 1,
            node_counter: 1,
            serve_counter: 1,
            layers: Vec::new(),
            write: WriteFile {
                id: Uuid::from_u128(number + 1000),
                parent: None,
                data: "write.data".to_owned(),
                index: "write.index".to_owned(),
            },
            file_system_made: true,
        }
    }

    /// The spec of volume `number`, with its directory and its write data
    /// file made.
    pub(crate) fn spec(&self, number: u128) -> VolumeSpec {
        let spec = Self::bare(number);
        let directory = self.config.directory_of(spec.id);
        std::fs::create_dir(&directory).unwrap();
        std::fs::write(directory.join(&spec.write.data), b"made-up bytes").unwrap();
        spec
    }

    /// The record of a volume as its file has it. A volume whose directory
    /// is gone has none.
    pub(crate) fn record(&self, volume: Uuid) -> Option<Record> {
        let dir = match RecordDir::open(&self.config.directory_of(volume)) {
            Err(RecordError::NoDirectory) => return None,
            dir => dir.unwrap(),
        };
        dir.read(BOOT).unwrap()
    }

    /// Puts a stopped record at rest, when it takes that, and removes every
    /// file of the volume but the files of its record, as a caller does
    /// before it forgets a volume that lives on.
    pub(crate) fn kept(&self, volume: Uuid) -> ForgetMode {
        if let Ok(dir) = RecordDir::open(&self.config.directory_of(volume))
            && let Ok(Some(record)) = dir.read(BOOT)
            && record.phase == Phase::Stopping
            && !record.at_rest
        {
            // A marked volume takes no rest: its forget is refused.
            let _ = dir.rest(&record.identity(), record.write.id);
        }
        let entries = std::fs::read_dir(self.config.directory_of(volume));
        for entry in entries.into_iter().flatten() {
            let path = entry.unwrap().path();
            let own = [RECORD_FILE, PENDING_FILE, LOCK_FILE, FLUSH_FAILED_FILE];
            if !own.iter().any(|name| path.ends_with(name)) {
                std::fs::remove_file(path).unwrap();
            }
        }
        ForgetMode::VolumeKept
    }

    /// Takes the calls that the fills saw since the last take.
    pub(crate) fn calls(&self) -> Vec<String> {
        std::mem::take(&mut *lock(&self.log))
    }
}
