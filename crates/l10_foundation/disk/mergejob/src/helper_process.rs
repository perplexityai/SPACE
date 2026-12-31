//! The merge helper as a process of its own: the starter, [`HelperProcess`],
//! and what the process does first, [`confine_helper`]. See "The helper
//! process" in `README.md`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ffi::OsString;
use std::fmt;
use std::fs::File;
use std::io;
use std::os::unix::fs::MetadataExt as _;
use std::os::unix::process::ExitStatusExt as _;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, OnceLock, PoisonError, Weak, mpsc};
use std::time::{Duration, Instant};

use nix::sys::statvfs::statvfs;
use pplx_space_disk_merge::{
    BuildOutcome, BuildRequest, HELPER_SUBCOMMAND, Helper, Pace, SourceLayer, build_outcome,
    merged_temporary_name, output_bound, write_request,
};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWriteExt as _};
use tokio::process::{Child, Command};
use tokio::runtime::Handle;
use tokio::sync::{oneshot, watch};

/// The helper's limit of data memory, in bytes.
const DATA_LIMIT_ENV: &str = "PPLX_MERGE_HELPER_DATA_LIMIT";
/// The process that started the helper.
const PARENT_ENV: &str = "PPLX_MERGE_HELPER_PARENT";

/// The directory that the helper holds locked while it lives.
const DIRECTORY_ENV: &str = "PPLX_MERGE_HELPER_DIRECTORY";

/// The workers of a runtime of the helper that names no number of them. Their
/// stacks count against the memory limit, so they must not grow with the
/// processors of the node.
const WORKERS_ENV: (&str, &str) = ("TOKIO_WORKER_THREADS", "2");

const STDOUT_LIMIT: usize = 64 * 1024;
const LINE_LIMIT: usize = 4 * 1024;
const LOGGED_LINES: usize = 200;
const REASON_LIMIT: usize = 512;
const ENDED: &str = "the helper was ended with the serving of the volume";
/// What an index of the engine says when it gets no memory.
const NO_INDEX_MEMORY: &str = "cannot take memory for";
/// What the engine says when the memory of a copy buffer is refused.
const NO_COPY_BUFFER: &str = "no copy buffer of ";
/// The panic of a runtime that gets no first thread, as when the limit leaves
/// no room for its stack.
const NO_THREAD: &str = "OS can't spawn worker thread";
/// The exit code of a process that ended by a panic.
const PANICKED: i32 = 101;

/// How long a helper may read and write nothing, unless set.
pub const STALL_LIMIT: Duration = Duration::from_secs(10 * 60);

/// The mappings that the largest limit of memory is made for.
pub const MOST_MAPPINGS: u64 = 2_000_000;

/// The data memory that a helper may take: a fixed part and a part for each
/// mapping of the run. It bounds heap and private writable maps, not the page
/// cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryLimit {
    pub base_bytes: u64,
    pub bytes_per_mapping: u64,
}

impl Default for MemoryLimit {
    fn default() -> Self {
        Self {
            base_bytes: 128 << 20,
            bytes_per_mapping: 440,
        }
    }
}

impl MemoryLimit {
    /// The limit for a build of `run`. A run with a layer of unknown mappings
    /// is given the limit for [`MOST_MAPPINGS`], and no run is given more.
    pub fn bytes_for(&self, run: &[SourceLayer]) -> u64 {
        let mappings = run
            .iter()
            .try_fold(0u64, |sum, layer| Some(sum.saturating_add(layer.mappings?)))
            .unwrap_or(MOST_MAPPINGS)
            .min(MOST_MAPPINGS);
        self.bytes_per_mapping
            .saturating_mul(mappings)
            .saturating_add(self.base_bytes)
    }
}

/// What a merge leaves free on the disk, unless set.
pub const RESERVE_BYTES: u64 = 4 << 30;

/// What a merge must leave and may add on the filesystem of the volume.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Room {
    /// Bytes that must still be free beside the merged file.
    pub reserve_bytes: u64,
    /// The most that this merge may add, if the caller has a ceiling.
    pub ceiling_bytes: Option<u64>,
}

impl Default for Room {
    fn default() -> Self {
        Self {
            reserve_bytes: RESERVE_BYTES,
            ceiling_bytes: None,
        }
    }
}

/// The helpers that run in one folder. It is forgotten once none does.
#[derive(Default)]
struct Gate {
    /// The path that each helper with a [`Place`] was started with, one for
    /// each place. A link may name another folder later, and a folder may be
    /// gone, so such a path is not always resolved to this folder again.
    names: Vec<PathBuf>,
    /// Tells the helpers that run to end. Each holds a receiver, in a
    /// [`Place`].
    end: watch::Sender<bool>,
}

/// What [`end_helper`] was asked for by one path, and no open has lifted.
#[derive(Default)]
struct Ended {
    /// The folders in which no helper starts.
    folders: BTreeSet<PathBuf>,
    /// The number of the last call that asked for it.
    asked: u64,
    /// Whether an end by this path found a folder. If none did, `folders` has
    /// only the path as it was given.
    found: bool,
}

#[derive(Default)]
struct Gates {
    /// By [`directory_key`].
    running: HashMap<PathBuf, Gate>,
    /// By the path as [`end_helper`] was given it.
    ended: BTreeMap<PathBuf, Ended>,
    /// Numbers the calls of [`end_helper`] and [`open_helper`].
    calls: u64,
}

impl Gates {
    fn is_ended(&self, folder: &Path) -> bool {
        self.ended
            .values()
            .any(|ended| ended.folders.contains(folder))
    }
}

fn gates() -> MutexGuard<'static, Gates> {
    static GATES: LazyLock<Mutex<Gates>> = LazyLock::new(Mutex::default);
    GATES.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One name for a folder, however its path is spelled; the path itself when it
/// cannot be resolved. Not to be called with the gates held: the filesystem can
/// be slow.
fn directory_key(directory: &Path) -> PathBuf {
    std::fs::canonicalize(directory).unwrap_or_else(|_| directory.to_owned())
}

/// Kills the helpers of `directory` and returns once each is reaped. They are
/// those of the folder that the path names, and those that were started with
/// the same spelling of the path. Until an [`open_helper`], none starts in those
/// folders, and none is started by this path, whatever it names by then.
///
/// One case is not waited for. When the runtime of a build is shut down, the
/// task that watches its helper is dropped: the helper is sent `SIGKILL` and is
/// not waited for, so this can return before its process has exited. A helper
/// that is being started just then may be sent it only after this returned.
pub async fn end_helper(directory: &Path) {
    let resolved = std::fs::canonicalize(directory);
    let there = resolved.is_ok();
    let ends: Vec<_> = {
        let mut gates = gates();
        let gates = &mut *gates;
        let mut folders: BTreeSet<PathBuf> = gates
            .running
            .iter()
            .filter(|(_, gate)| gate.names.iter().any(|name| name == directory))
            .map(|(folder, _)| folder.clone())
            .collect();
        let found = there || !folders.is_empty();
        folders.insert(resolved.unwrap_or_else(|_| directory.to_owned()));
        let ends = folders
            .iter()
            .filter_map(|folder| gates.running.get(folder))
            .map(|gate| {
                gate.end.send_replace(true);
                gate.end.clone()
            })
            .collect();
        gates.calls += 1;
        let ended = gates.ended.entry(directory.to_owned()).or_default();
        ended.asked = gates.calls;
        ended.folders.extend(folders);
        ended.found |= found;
        ends
    };
    for end in ends {
        end.closed().await;
    }
}

/// Lifts the ends that were asked before this call by the same spelling of
/// `directory`, or by a path that still names the folder it ended, or, where
/// the end found no folder, by a path that reaches what its spelling names by
/// now. When a
/// helper of such an end is not reaped, it first waits for that: an end that
/// was asked for is not taken back before its helper has seen it. A helper
/// whose runtime was shut down is not waited for, as said at [`end_helper`].
pub async fn open_helper(directory: &Path) {
    let key = directory_key(directory);
    let asked = {
        let mut gates = gates();
        gates.calls += 1;
        gates.calls
    };
    loop {
        // Which of the ended paths name the folder now. Not resolved with the
        // gates held.
        let spelled: Vec<PathBuf> = gates().ended.keys().cloned().collect();
        let same: BTreeSet<PathBuf> = spelled
            .into_iter()
            .filter(|spelled| directory_key(spelled) == key)
            .collect();
        let busy = {
            let mut gates = gates();
            let lifts = |spelled: &PathBuf, ended: &Ended| {
                // A folder that the end was for. Where the end found none, any
                // folder that the path names by now.
                let of_folder =
                    same.contains(spelled) && (ended.folders.contains(&key) || !ended.found);
                ended.asked < asked && (spelled == directory || of_folder)
            };
            // Each helper in an ended folder was told to end, and none starts there.
            let busy = gates
                .ended
                .iter()
                .filter(|(spelled, ended)| lifts(spelled, ended))
                .flat_map(|(_, ended)| &ended.folders)
                .find_map(|folder| gates.running.get(folder))
                .map(|gate| gate.end.clone());
            if busy.is_none() {
                gates.ended.retain(|spelled, ended| !lifts(spelled, ended));
            }
            busy
        };
        let Some(end) = busy else {
            return;
        };
        end.closed().await;
    }
}

/// The place of a helper at the gate of its folder, held until its process is
/// reaped, or until the runtime that runs it is gone.
struct Place {
    end: Option<watch::Receiver<bool>>,
    /// The key of the gate.
    folder: PathBuf,
    /// The path that the helper was started with.
    name: PathBuf,
}

impl Place {
    async fn told_to_end(&mut self) {
        if let Some(end) = &mut self.end {
            let _ = end.wait_for(|end| *end).await;
        }
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        let mut gates = gates();
        drop(self.end.take());
        // Its path goes with it, also while other places hold the gate.
        if let Some(gate) = gates.running.get_mut(&self.folder)
            && let Some(at) = gate.names.iter().position(|name| *name == self.name)
        {
            gate.names.swap_remove(at);
        }
        // A gate is kept only while a helper has a place at it.
        gates
            .running
            .retain(|_, gate| gate.end.receiver_count() > 0);
    }
}

/// Lets a helper start that works in the folder `resolved`, asked for by the
/// path `spelled`, unless it is ended.
fn enter_gate(spelled: &Path, resolved: &Path) -> Option<Place> {
    // What the path names by now, as a link may have changed.
    let now = directory_key(spelled);
    let mut gates = gates();
    if gates.ended.contains_key(spelled) || gates.is_ended(resolved) || gates.is_ended(&now) {
        return None;
    }
    let gate = gates.running.entry(resolved.to_owned()).or_default();
    gate.names.push(spelled.to_owned());
    Some(Place {
        end: Some(gate.end.subscribe()),
        folder: resolved.to_owned(),
        name: spelled.to_owned(),
    })
}

/// A helper whose process is not reaped yet.
struct Unreaped {
    /// Gone once nobody waits for the build.
    waiter: Weak<()>,
    /// Its sender is dropped once the process is reaped, or with the task that
    /// watches it, when the runtime of that task is shut down.
    reaped: watch::Receiver<()>,
}

fn unreaped() -> MutexGuard<'static, Vec<Unreaped>> {
    static UNREAPED: Mutex<Vec<Unreaped>> = Mutex::new(Vec::new());
    UNREAPED.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Waits until no helper of a dropped build is left. Such a build has freed its
/// place at the gate while its process may still run, so a helper that starts
/// then would be one more than the gate lets run. A helper whose runtime was
/// shut down is not waited for: it is sent `SIGKILL` and may not have exited.
async fn reaped_the_dropped() {
    loop {
        let dropped = {
            let mut unreaped = unreaped();
            unreaped.retain(|helper| helper.reaped.has_changed().is_ok());
            unreaped
                .iter()
                .find(|helper| helper.waiter.strong_count() == 0)
                .map(|helper| helper.reaped.clone())
        };
        let Some(mut reaped) = dropped else {
            return;
        };
        // Nothing is sent: it ends when the sender is dropped.
        let _ = reaped.changed().await;
    }
}

/// Builds in a new process: `program args.. merge-layers`, which is to call
/// [`confine_helper`] before it reads the request. Nothing of this process's
/// environment is passed on. The variables of the new one are set in this
/// order, a later one over an earlier one of the same name:
/// `TOKIO_WORKER_THREADS=2`; `env`; the pace variables, if
/// [`HelperProcess::with_pace`] was used; and `PPLX_MERGE_HELPER_DIRECTORY`,
/// `PPLX_MERGE_HELPER_DATA_LIMIT` and `PPLX_MERGE_HELPER_PARENT`. Its stderr
/// goes to the log.
/// Dropping the future, or [`end_helper`], kills it and reaps it. A build
/// that comes to start a helper while one of a dropped future is not reaped
/// waits for that; a start that is already past this wait is not held. The path
/// of the folder is resolved once for each build, and the helper and the
/// cleanup after it use what it resolved to.
///
/// The reaps and the waits for them hold while the runtime of the build runs.
/// When it is shut down, the helper is sent `SIGKILL` and is not waited for.
#[derive(Clone)]
pub struct HelperProcess {
    program: PathBuf,
    args: Vec<OsString>,
    env: Vec<(OsString, OsString)>,
    limit: MemoryLimit,
    room: Room,
    stall_limit: Duration,
    pace: Option<Pace>,
    /// Reads the free bytes of the filesystem of a directory.
    free: fn(&Path) -> io::Result<u64>,
}

/// The names of `env` only: its values may be secrets.
impl fmt::Debug for HelperProcess {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<_> = self.env.iter().map(|(name, _)| name).collect();
        f.debug_struct("HelperProcess")
            .field("program", &self.program)
            .field("args", &self.args)
            .field("env_names", &names)
            .field("limit", &self.limit)
            .field("room", &self.room)
            .field("stall_limit", &self.stall_limit)
            .field("pace", &self.pace)
            .finish()
    }
}

impl HelperProcess {
    pub fn new(program: PathBuf, args: Vec<OsString>, env: Vec<(OsString, OsString)>) -> Self {
        Self {
            program,
            args,
            env,
            limit: MemoryLimit::default(),
            room: Room::default(),
            stall_limit: STALL_LIMIT,
            pace: None,
            free: free_bytes,
        }
    }

    pub fn with_memory_limit(mut self, limit: MemoryLimit) -> Self {
        self.limit = limit;
        self
    }

    pub fn with_room(mut self, room: Room) -> Self {
        self.room = room;
        self
    }

    /// The helper is killed, and the build is `Failed`, when it has read and
    /// written nothing for `limit`: [`STALL_LIMIT`] unless set. A helper that
    /// waits for the lock of the directory counts as one that does nothing.
    pub fn with_stall_limit(mut self, limit: Duration) -> Self {
        self.stall_limit = limit;
        self
    }

    /// Sets the helper's reads in flight and its cap on MiB a second, in the
    /// two variables that [`Pace::from_env`] reads there, over what `env`
    /// gave for them. Without it they are what `env` says.
    pub fn with_pace(mut self, pace: Pace) -> Self {
        self.pace = Some(pace);
        self
    }

    /// Why this build must not start, if it must not.
    fn refusal(&self, request: &BuildRequest) -> Option<BuildOutcome> {
        let bound = output_bound(&request.run);
        // What the build adds: it first removes a file that an earlier one left.
        let added = bound.saturating_sub(left_behind(request));
        if let Some(ceiling) = self.room.ceiling_bytes
            && added > ceiling
        {
            return Some(BuildOutcome::NoRoom {
                reason: format!("the merge may add {added} bytes, and its ceiling is {ceiling}"),
            });
        }
        let free = match (self.free)(&request.directory) {
            Ok(free) => free,
            Err(error) => {
                return Some(BuildOutcome::Failed {
                    reason: format!("cannot read the free space: {error}"),
                });
            }
        };
        let reserve = self.room.reserve_bytes;
        (added.saturating_add(reserve) > free).then(|| BuildOutcome::NoRoom {
            reason: format!(
                "the merge may add {added} bytes and {reserve} must stay free, and {free} are free"
            ),
        })
    }

    /// `request` has the resolved path of the folder that was asked for as
    /// `spelled`.
    async fn run(&self, spelled: &Path, request: BuildRequest) -> io::Result<BuildOutcome> {
        let mut input = Vec::new();
        // A request that cannot be written now cannot be on a later try.
        if let Err(error) = write_request(&request, &mut input) {
            return Ok(BuildOutcome::Unmergeable {
                reason: format!("the request cannot be written: {error}"),
            });
        }
        let mut command = Command::new(&self.program);
        command
            .args(&self.args)
            .arg(HELPER_SUBCOMMAND)
            .env_clear()
            .env(WORKERS_ENV.0, WORKERS_ENV.1)
            .envs(self.env.iter().map(|(name, value)| (name, value)))
            .envs(self.pace.iter().flat_map(Pace::vars))
            .env(DIRECTORY_ENV, &request.directory)
            .env(
                DATA_LIMIT_ENV,
                self.limit.bytes_for(&request.run).to_string(),
            )
            .env(PARENT_ENV, std::process::id().to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        reaped_the_dropped().await;
        let Some(place) = enter_gate(spelled, &request.directory) else {
            return Ok(BuildOutcome::Failed {
                reason: ENDED.to_owned(),
            });
        };
        // A task of its own holds the child, so that it is also reaped when
        // nobody waits for the build any more, while the runtime runs.
        let (answer, answered) = oneshot::channel();
        let helper = self.clone();
        // Dropped with this future, and so before the act frees its place.
        let waiter = Arc::new(());
        let (reaped, seen) = watch::channel(());
        unreaped().push(Unreaped {
            waiter: Arc::downgrade(&waiter),
            reaped: seen,
        });
        tokio::spawn(async move {
            let _reaped = reaped;
            helper.watch(command, input, request, place, answer).await;
        });
        answered
            .await
            .map_err(|_| io::Error::other("the task of the helper is gone"))?
    }

    async fn watch(
        self,
        command: Command,
        input: Vec<u8>,
        request: BuildRequest,
        mut place: Place,
        mut answer: oneshot::Sender<io::Result<BuildOutcome>>,
    ) {
        let outcome = match spawn(command).await {
            Ok(child) => {
                let outcome = self
                    .watched(child, input, &request, &mut place, &mut answer)
                    .await;
                // Nobody waits: a later helper may write that name by now.
                if !answer.is_closed() && !matches!(outcome, Ok(BuildOutcome::Built { .. })) {
                    remove_temporary(&request);
                }
                outcome
            }
            // No helper of this attempt, so no file of one.
            Err(error) => Err(error),
        };
        // Before the answer: a caller that has it may count the helper as gone.
        drop(place);
        let _ = answer.send(outcome);
    }

    async fn watched(
        &self,
        mut child: Child,
        input: Vec<u8>,
        request: &BuildRequest,
        place: &mut Place,
        waiter: &mut oneshot::Sender<io::Result<BuildOutcome>>,
    ) -> io::Result<BuildOutcome> {
        let (stdin, stdout, stderr) =
            (child.stdin.take(), child.stdout.take(), child.stderr.take());
        let (Some(mut stdin), Some(stdout), Some(stderr)) = (stdin, stdout, stderr) else {
            return Err(io::Error::other("the helper has no pipes"));
        };
        let send = async move {
            // A helper that ended before it read says why by its exit.
            let _ = stdin.write_all(&input).await;
        };
        let pid = child.id();
        let work = async {
            let ((), answer, said) = tokio::join!(send, answer(stdout), log(stderr, request));
            let status = child.wait().await?;
            Ok::<_, io::Error>(outcome(status, &answer?, &said?))
        };
        let reserve = self.room.reserve_bytes;
        let gone = || {
            Err(BuildOutcome::Failed {
                reason: ENDED.to_owned(),
            })
        };
        let ended = tokio::select! {
            ended = work => Ok(ended),
            () = place.told_to_end() => gone(),
            () = waiter.closed() => gone(),
            () = stalled(pid, self.stall_limit) => Err(BuildOutcome::Failed {
                reason: format!(
                    "the helper made no progress for {} s and was ended",
                    self.stall_limit.as_secs()
                ),
            }),
            free = short_of_room(self.free, &request.directory, reserve) => {
                Err(BuildOutcome::NoRoom {
                    reason: format!(
                        "{reserve} bytes must stay free, and {free} are free, so the helper was ended"
                    ),
                })
            }
        };
        match ended {
            Ok(ended) => ended,
            Err(outcome) => {
                // Waits for the end, so that no write comes after this.
                child.kill().await?;
                Ok(outcome)
            }
        }
    }
}

impl Helper for HelperProcess {
    async fn build(&self, request: &BuildRequest) -> BuildOutcome {
        // Resolved once. The lock of the helper, all its work on files and the
        // cleanup here then stay in one folder, also when a link in the path
        // changes meanwhile.
        let resolved = match std::fs::canonicalize(&request.directory) {
            Ok(directory) => BuildRequest {
                directory,
                ..request.clone()
            },
            Err(error) => {
                return BuildOutcome::Failed {
                    reason: format!("cannot resolve the volume directory: {error}"),
                };
            }
        };
        if let Some(refused) = self.refusal(&resolved) {
            return refused;
        }
        self.run(&request.directory, resolved)
            .await
            .unwrap_or_else(|error| BuildOutcome::Failed {
                reason: format!("cannot run the helper: {error}"),
            })
    }
}

/// Removes what a helper that has ended left: a killed one leaves its
/// temporary file. Another helper of the directory may write that name, as
/// while this one waited for the lock, so it is removed only with the lock,
/// and left while another holds it.
fn remove_temporary(request: &BuildRequest) {
    let Ok(directory) = File::open(&request.directory) else {
        return;
    };
    // Held until the file is removed.
    if directory.try_lock().is_err() {
        return;
    }
    let temporary = request.directory.join(merged_temporary_name(&request.file));
    if let Err(error) = std::fs::remove_file(temporary)
        && error.kind() != io::ErrorKind::NotFound
    {
        tracing::warn!(merged = %request.merged, %error, "a temporary file was not removed");
    }
    // A process that another thread starts holds the descriptor until it execs.
    let _ = directory.unlock();
}

/// The blocks that a process without privilege may take.
fn free_bytes(directory: &Path) -> io::Result<u64> {
    let found = statvfs(directory)?;
    // The counts are `u64` on x86-64 Linux, and narrower on some targets, so
    // the conversion that clippy calls useless here is needed there.
    #[allow(clippy::useless_conversion)]
    Ok(u64::from(found.blocks_available()).saturating_mul(u64::from(found.fragment_size())))
}

/// Ends when less than `reserve` bytes are free, with the bytes that are:
/// others write to the filesystem while a build runs.
async fn short_of_room(free: fn(&Path) -> io::Result<u64>, directory: &Path, reserve: u64) -> u64 {
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        if let Ok(free) = free(directory)
            && free < reserve
        {
            return free;
        }
    }
}

/// Ends when the process `pid` has read and written no byte for `limit`, as
/// the kernel counts its calls. It never ends where the count cannot be read.
async fn stalled(pid: Option<u32>, limit: Duration) {
    let counts = pid.map(|pid| format!("/proc/{pid}/io"));
    let moved = || {
        let counts = std::fs::read_to_string(counts.as_ref()?).ok()?;
        let of = |name: &str| {
            let line = counts.lines().find_map(|line| line.strip_prefix(name))?;
            line.trim().parse::<u64>().ok()
        };
        Some((of("rchar:")?, of("wchar:")?))
    };
    let every = (limit / 4).min(Duration::from_secs(10));
    let mut last = moved();
    let mut since = Instant::now();
    while last.is_some() {
        tokio::time::sleep(every).await;
        let now = moved();
        if now != last {
            (last, since) = (now, Instant::now());
        } else if since.elapsed() >= limit {
            return;
        }
    }
    std::future::pending().await
}

/// The bytes of a temporary file of this merge that no helper can be writing:
/// a helper writes it only with the lock of the directory, which is free.
fn left_behind(request: &BuildRequest) -> u64 {
    let Ok(directory) = File::open(&request.directory) else {
        return 0;
    };
    // Held until the size is read.
    if directory.try_lock().is_err() {
        return 0;
    }
    let temporary = request.directory.join(merged_temporary_name(&request.file));
    let bytes = match std::fs::symlink_metadata(temporary) {
        // Its blocks, not its length: space is held past the end.
        Ok(found) if found.is_file() => found.blocks().saturating_mul(512),
        _ => 0,
    };
    // Not left to the close: a process that starts meanwhile holds the
    // descriptor until its program begins, and the lock with it.
    let _ = directory.unlock();
    bytes
}

type Spawn = (Command, Handle, oneshot::Sender<io::Result<Child>>);

/// Spawns on one thread that lives as long as the process. A helper is killed
/// when the thread that spawned it ends, and a thread of a runtime may end
/// while the process goes on.
async fn spawn(command: Command) -> io::Result<Child> {
    static SPAWNER: OnceLock<io::Result<mpsc::Sender<Spawn>>> = OnceLock::new();
    let spawner = SPAWNER.get_or_init(|| {
        let (sender, asked) = mpsc::channel::<Spawn>();
        std::thread::Builder::new()
            .name("merge-spawner".to_owned())
            .spawn(move || {
                for (mut command, runtime, answer) in asked {
                    let _entered = runtime.enter();
                    // A child that nobody waits for any more is killed by
                    // its drop.
                    let _ = answer.send(command.spawn());
                }
            })
            .map(|_| sender)
    });
    let gone = || io::Error::other("the thread that starts helpers is gone");
    let (answer, spawned) = oneshot::channel();
    spawner
        .as_ref()
        .map_err(|_| gone())?
        .send((command, Handle::current(), answer))
        .map_err(|_| gone())?;
    spawned.await.map_err(|_| gone())?
}

/// Reads stdout to its end and keeps as much as an answer may have, and one
/// byte more, so that a longer one is seen as such.
async fn answer(mut stdout: impl AsyncRead + Unpin) -> io::Result<Vec<u8>> {
    let mut kept = Vec::new();
    let mut buffer = [0; 4096];
    loop {
        let read = stdout.read(&mut buffer).await?;
        if read == 0 {
            return Ok(kept);
        }
        let room = (STDOUT_LIMIT + 1).saturating_sub(kept.len()).min(read);
        kept.extend_from_slice(buffer.get(..room).unwrap_or_default());
    }
}

/// What the helper wrote to stderr, as far as the outcome needs it.
#[derive(Default)]
struct Said {
    last: String,
    /// The allocator said that it got no memory.
    no_memory: bool,
    /// A runtime panicked as it got no thread.
    no_thread: bool,
    lines: usize,
}

impl Said {
    fn line(&mut self, line: &[u8], request: &BuildRequest) {
        let line = String::from_utf8_lossy(line);
        if line.trim().is_empty() {
            return;
        }
        self.no_memory |=
            line.starts_with("memory allocation of ") && line.ends_with(" bytes failed");
        self.no_thread |= line.starts_with(NO_THREAD);
        self.lines += 1;
        if self.lines <= LOGGED_LINES {
            tracing::info!(merged = %request.merged, line = %line, "merge helper");
        } else if self.lines == LOGGED_LINES + 1 {
            tracing::info!(merged = %request.merged, "merge helper: more lines are not logged");
        }
        self.last = line.into_owned();
    }
}

async fn log(mut stderr: impl AsyncRead + Unpin, request: &BuildRequest) -> io::Result<Said> {
    let mut said = Said::default();
    let mut line = Vec::new();
    let mut buffer = [0; 4096];
    loop {
        let read = stderr.read(&mut buffer).await?;
        for &byte in buffer.get(..read).unwrap_or_default() {
            if byte == b'\n' {
                said.line(&line, request);
                line.clear();
            } else if line.len() < LINE_LIMIT {
                line.push(byte);
            }
        }
        if read == 0 {
            said.line(&line, request);
            return Ok(said);
        }
    }
}

fn outcome(status: ExitStatus, answer: &[u8], said: &Said) -> BuildOutcome {
    match build_outcome(status.code(), answer) {
        BuildOutcome::Failed { mut reason } => {
            // A kill from outside is SIGKILL, and says nothing of this limit.
            let no_memory = (status.signal() == Some(nix::libc::SIGABRT) && said.no_memory)
                || (status.code() == Some(PANICKED) && said.no_thread)
                || reason.contains(NO_INDEX_MEMORY)
                || reason.contains(NO_COPY_BUFFER);
            if let Some(signal) = status.signal() {
                reason.push_str(&format!(", signal {signal}"));
            }
            if !said.last.is_empty() {
                reason.push_str(": ");
                reason.extend(said.last.chars().take(REASON_LIMIT));
            }
            if no_memory {
                BuildOutcome::OutOfMemory { reason }
            } else {
                BuildOutcome::Failed { reason }
            }
        }
        other => other,
    }
}

/// The first thing that the helper process does, before it reads the request.
/// The process then ends with the one that started it, it asks the host to kill
/// it first when memory is short, its data memory is limited, and it holds the
/// lock of the volume directory for as long as it lives. It waits for that
/// lock, so it does not work beside an older helper of the directory.
///
/// An `Err` says why it could not; the process must then end as failed, with
/// nothing built. The caller must not lock the directory itself.
#[cfg(target_os = "linux")]
pub fn confine_helper() -> Result<(), String> {
    use nix::sys::{prctl, resource, signal};

    static DIRECTORY: OnceLock<File> = OnceLock::new();
    let value = |name: &str| std::env::var_os(name).ok_or_else(|| format!("{name} is not set"));
    let number = |name: &str| {
        value(name)?
            .to_str()
            .and_then(|value| value.parse::<u64>().ok())
            .ok_or_else(|| format!("{name} is not a number"))
    };
    let limit = number(DATA_LIMIT_ENV)?;
    let parent = number(PARENT_ENV)?;
    let directory = PathBuf::from(value(DIRECTORY_ENV)?);
    prctl::set_pdeathsig(signal::Signal::SIGKILL)
        .map_err(|error| format!("cannot ask to end with the starter: {error}"))?;
    // The starter may have ended before that was asked.
    if u64::try_from(nix::unistd::getppid().as_raw()) != Ok(parent) {
        return Err("the starter of the helper is gone".to_owned());
    }
    if let Err(error) = std::fs::write("/proc/self/oom_score_adj", "1000") {
        eprintln!("the helper is not the first to be killed for memory: {error}");
    }
    resource::setrlimit(resource::Resource::RLIMIT_DATA, limit, limit)
        .map_err(|error| format!("cannot limit the memory to {limit} bytes: {error}"))?;
    let locked = File::open(&directory)
        .and_then(|directory| directory.lock().map(|()| directory))
        .map_err(|error| format!("cannot lock the volume directory: {error}"))?;
    // Kept open, and so locked, until the process ends.
    let _ = DIRECTORY.set(locked);
    Ok(())
}

#[cfg(not(target_os = "linux"))]
pub fn confine_helper() -> Result<(), String> {
    Err("a memory limit is made on Linux only".to_owned())
}

#[cfg(test)]
#[cfg(target_os = "linux")]
mod tests;
