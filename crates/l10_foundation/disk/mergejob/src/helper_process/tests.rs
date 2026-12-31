//! The helper is this test program, run again: a `child_` test is its
//! `merge-layers` subcommand, and does nothing when no starter asked for it. It
//! confines itself and merges sealed layer files with the engine. Only
//! `child_that_goes_on_steadily` and `child_that_never_ends_its_file` have a
//! stand-in for the engine: a real merge of small files cannot be held at a
//! point of its build.

use std::ffi::{OsStr, OsString};
use std::fs;
use std::future::Future;
use std::os::unix::ffi::OsStrExt as _;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::Poll;
use std::time::Duration;

use nix::sys::resource::{Resource, setrlimit};
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
use pplx_space_disk_engine::lsmt_file::backend::local::LocalFile;
use pplx_space_disk_engine::lsmt_file::io::virtual_file::VirtualFile;
use pplx_space_disk_engine::lsmt_file::{
    LayerInfo, SealedLayer, create_file_rw, open_files_ro_unchecked, read_seal_proof, stack_files,
};
use pplx_space_disk_merge::{
    BuildOutcome, BuildRequest, EXIT_BAD_REQUEST, EXIT_FAILED, EngineFiles, Helper as _,
    LayerFiles, MIB_PER_SECOND_VAR, MergedIds, Pace, READS_IN_FLIGHT_VAR, SourceLayer,
    merged_file_name, merged_temporary_name, output_bound, read_request, run_helper,
};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use super::{
    DATA_LIMIT_ENV, DIRECTORY_ENV, ENDED, HelperProcess, MOST_MAPPINGS, MemoryLimit, Room,
    confine_helper, end_helper, open_helper,
};

const SETTING: &str = "SPACE_VOLUME_MERGE_READ_AHEAD_BYTES";
const SIZE: u64 = 3 * 1024 * 1024;

fn child() {
    child_with(|request| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let files = EngineFiles::new(runtime.handle().clone());
        run_helper(request, &files, &mut std::io::stdout())
    });
}

/// Confines itself, reads the request and ends with the code of `run`.
fn child_with(run: impl FnOnce(&BuildRequest) -> i32) {
    if std::env::var_os(DATA_LIMIT_ENV).is_none() {
        return;
    }
    // The answer is a line of its own, after what the test program printed.
    println!();
    let code = match confine_helper() {
        Err(error) => {
            eprintln!("{error}");
            EXIT_FAILED
        }
        Ok(()) => match read_request(&mut std::io::stdin()) {
            Ok(request) => run(&request),
            Err(error) => {
                eprintln!("{error}");
                EXIT_BAD_REQUEST
            }
        },
    };
    std::process::exit(code);
}

#[test]
fn child_that_merges() {
    child();
}

/// Where the stand-in for the engine holds its build.
#[derive(Clone, Copy)]
enum Held {
    /// It writes on and on for 1.4 s, and ends.
    Steadily,
    /// It writes once and does not end.
    Forever,
}

struct StandIn(Held);

impl LayerFiles for StandIn {
    /// The digest that the request names for the layer.
    type Source = String;

    fn open(&self, _: &Path, layer: &SourceLayer) -> Result<String, String> {
        layer.digest.clone().ok_or_else(|| "no digest".to_owned())
    }

    fn digest(&self, source: &String) -> Result<String, String> {
        Ok(source.clone())
    }

    fn plan(&self, _: &[String]) -> Result<u64, String> {
        Ok(1)
    }

    fn build(&self, _: &[String], target: &Path, _: &MergedIds<'_>) -> Result<(), String> {
        let write = || fs::write(target, b"merged").map_err(|error| error.to_string());
        write()?;
        match self.0 {
            Held::Steadily => {
                for _ in 0..14 {
                    std::thread::sleep(Duration::from_millis(100));
                    write()?;
                }
            }
            Held::Forever => std::thread::sleep(Duration::from_secs(60)),
        }
        Ok(())
    }

    fn equals_run(&self, _: &[String], _: &Path) -> Result<bool, String> {
        Ok(true)
    }
}

#[test]
fn child_that_goes_on_steadily() {
    child_with(|request| run_helper(request, &StandIn(Held::Steadily), &mut std::io::stdout()));
}

#[test]
fn child_that_never_ends_its_file() {
    child_with(|request| run_helper(request, &StandIn(Held::Forever), &mut std::io::stdout()));
}

#[test]
fn child_that_reads_its_settings() {
    if std::env::var_os(DATA_LIMIT_ENV).is_some() {
        assert_eq!(std::env::var(SETTING).as_deref(), Ok("4096"));
        assert_eq!(std::env::var_os("PATH"), None);
        child();
    }
}

/// A runtime that names no number of workers takes it from the environment.
#[test]
fn child_that_counts_its_workers() {
    if std::env::var_os(DATA_LIMIT_ENV).is_some() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        assert_eq!(runtime.metrics().num_workers(), 2);
        child();
    }
}

#[test]
fn child_that_reads_its_pace() {
    if std::env::var_os(DATA_LIMIT_ENV).is_some() {
        assert_eq!(Pace::from_env(), Pace::new(3, 64));
        child();
    }
}

/// The limit that it was given is past what it may set.
#[test]
fn child_that_cannot_set_its_limit() {
    if std::env::var_os(DATA_LIMIT_ENV).is_some() {
        setrlimit(Resource::RLIMIT_DATA, 1 << 30, 1 << 30).unwrap();
        child();
    }
}

const SMALL: MemoryLimit = MemoryLimit {
    base_bytes: 256 << 20,
    bytes_per_mapping: 0,
};

const NO_RESERVE: Room = Room {
    reserve_bytes: 0,
    ceiling_bytes: None,
};

fn helper(child: &str) -> HelperProcess {
    let program = std::env::current_exe().unwrap();
    let test = format!("helper_process::tests::{child}");
    let args = [test.as_str(), "--exact", "--nocapture"].map(OsString::from);
    // No reserve: these tests do not depend on the free space of the machine.
    HelperProcess::new(program, args.to_vec(), Vec::new())
        .with_memory_limit(SMALL)
        .with_room(NO_RESERVE)
}

/// A starter of a program that is not there.
fn absent() -> HelperProcess {
    HelperProcess::new("/nonexistent".into(), Vec::new(), Vec::new()).with_room(NO_RESERVE)
}

fn local(path: &Path) -> Arc<dyn VirtualFile> {
    Arc::new(LocalFile::open_rw(path, true).unwrap())
}

/// Seals a layer file that writes `byte` to sector 0 and to the sector `own`.
fn seal(directory: &Path, name: &str, id: Uuid, parent: Option<Uuid>, own: u64, byte: u8) {
    let index_path = directory.join(format!("{name}.index"));
    on_a_thread(async {
        let data = local(&directory.join(name));
        let mut info = LayerInfo::new(data, Some(local(&index_path)), SIZE);
        info.uuid = id;
        info.parent_uuid = parent;
        let file = create_file_rw(info).await.unwrap();
        for sector in [0, own] {
            file.write_at(sector * 512, &[byte; 512]).await.unwrap();
        }
        file.close_seal().await.unwrap();
    });
    fs::remove_file(index_path).unwrap();
}

/// A request to merge the two sealed layers that it makes in `directory`.
fn request(directory: &Path) -> BuildRequest {
    let merged = Uuid::from_u128(9);
    let ids = [Uuid::from_u128(1), Uuid::from_u128(2)];
    let run = [(ids[0], None, 1_u8), (ids[1], Some(ids[0]), 2)].map(|(id, parent, byte)| {
        let name = format!("{byte}.layer");
        seal(directory, &name, id, parent, u64::from(byte) * 8, byte);
        let bytes = fs::read(directory.join(&name)).unwrap();
        SourceLayer {
            id,
            size: bytes.len() as u64,
            mappings: Some(2),
            digest: Some(
                Sha256::digest(&bytes)
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect(),
            ),
            file: Some(name),
            key: None,
        }
    });
    BuildRequest {
        name_by_piece_list: false,
        under_stands_for: Vec::new(),
        stands_for: vec![ids[1]],
        directory: directory.to_owned(),
        run: run.to_vec(),
        merged,
        file: merged_file_name(merged),
        under: None,
        least_gain: None,
    }
}

/// Drives `work` on a thread of its own, as a test may be on a runtime.
fn on_a_thread<T: Send>(work: impl Future<Output = T> + Send) -> T {
    std::thread::scope(|scope| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        scope.spawn(move || runtime.block_on(work)).join().unwrap()
    })
}

/// The disk through the layer files `names`, the oldest first.
fn disk(directory: &Path, names: &[&str]) -> Vec<u8> {
    on_a_thread(async {
        let mut layers = Vec::new();
        for name in names {
            let file = local(&directory.join(name));
            let proof = read_seal_proof(&file).await.unwrap();
            layers.push(SealedLayer { file, proof });
        }
        let lower = open_files_ro_unchecked(&layers).await.unwrap();
        let top = tempfile::tempdir().unwrap();
        let mut info = LayerInfo::new(
            local(&top.path().join("data")),
            Some(local(&top.path().join("index"))),
            SIZE,
        );
        info.parent_uuid = Some(lower.get_uuid(0).unwrap());
        let upper = create_file_rw(info).await.unwrap();
        let stack = stack_files(upper, &lower).await.unwrap();
        let mut disk = vec![0; usize::try_from(SIZE).unwrap()];
        assert_eq!(stack.read_at_into(0, &mut disk).await.unwrap(), disk.len());
        disk
    })
}

/// A volume directory with a request, and the lock that an older helper of the
/// directory would hold, so that a new helper waits for it.
struct Locked {
    directory: tempfile::TempDir,
    request: BuildRequest,
    lock: fs::File,
}

impl Locked {
    fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let request = request(directory.path());
        let lock = fs::File::open(directory.path()).unwrap();
        lock.lock().unwrap();
        Self {
            directory,
            request,
            lock,
        }
    }

    fn temporary(&self) -> PathBuf {
        let name = merged_temporary_name(&self.request.file);
        self.directory.path().join(name)
    }

    fn merged(&self) -> PathBuf {
        self.directory.path().join(&self.request.file)
    }
}

/// The process of the helper of `directory`, once it has started its program.
fn helper_of(directory: &Path) -> Option<i32> {
    let name = [DIRECTORY_ENV.as_bytes(), b"="].concat();
    let folder = directory.canonicalize().ok()?;
    fs::read_dir("/proc").unwrap().find_map(|entry| {
        let pid = entry.ok()?.file_name().to_str()?.parse().ok()?;
        let environment = fs::read(format!("/proc/{pid}/environ")).ok()?;
        environment
            .split(|byte| *byte == 0)
            .filter_map(|variable| variable.strip_prefix(name.as_slice()))
            .any(|path| {
                let path = Path::new(OsStr::from_bytes(path));
                path.canonicalize().is_ok_and(|path| path == folder)
            })
            .then_some(pid)
    })
}

/// Whether the kernel has `pid` as one that is blocked on a file lock.
fn waits_for_a_lock(pid: i32) -> bool {
    let pid = pid.to_string();
    fs::read_to_string("/proc/locks")
        .unwrap()
        .lines()
        .any(|line| {
            let mut words = line.split_whitespace().skip(1);
            words.next() == Some("->") && words.nth(3) == Some(&pid)
        })
}

/// Gone, or ended and not yet waited for.
fn has_ended(pid: i32) -> bool {
    fs::read_to_string(format!("/proc/{pid}/stat")).map_or(true, |stat| stat.contains(") Z "))
}

/// Drives `build` until its helper runs.
async fn started<F: Future>(build: &mut Pin<Box<F>>, directory: &Path) -> i32
where
    F::Output: std::fmt::Debug,
{
    let asked = tokio::time::Instant::now();
    loop {
        if let Some(pid) = helper_of(directory) {
            return pid;
        }
        assert!(asked.elapsed() < Duration::from_secs(10));
        let early = tokio::time::timeout(Duration::from_millis(20), &mut *build).await;
        assert!(early.is_err(), "{early:?}");
    }
}

fn assert_built(outcome: &BuildOutcome) {
    assert!(matches!(outcome, BuildOutcome::Built { .. }), "{outcome:?}");
}

#[tokio::test]
async fn a_merge_in_a_helper_process_reads_as_its_run() {
    let directory = tempfile::tempdir().unwrap();
    let request = request(directory.path());
    let names = ["1.layer", "2.layer"];
    let before = disk(directory.path(), &names);

    let outcome = helper("child_that_merges").build(&request).await;

    assert_built(&outcome);
    let after = disk(directory.path(), &[&request.file]);
    assert!(after == before);
    assert_eq!((after[0], after[8 * 512], after[16 * 512]), (2, 1, 2));
}

#[tokio::test]
async fn a_build_past_the_limit_is_out_of_memory_and_leaves_no_file() {
    let directory = tempfile::tempdir().unwrap();
    let request = request(directory.path());
    let none = MemoryLimit {
        base_bytes: 64 << 10,
        bytes_per_mapping: 0,
    };

    let outcome = helper("child_that_merges")
        .with_memory_limit(none)
        .build(&request)
        .await;

    assert!(
        matches!(outcome, BuildOutcome::OutOfMemory { .. }),
        "{outcome:?}"
    );
    assert!(!directory.path().join(&request.file).exists());
    let temporary = merged_temporary_name(&request.file);
    assert!(!directory.path().join(temporary).exists());
}

#[test]
fn the_debug_text_of_a_starter_holds_no_value_of_its_environment() {
    let env = vec![("STORE_TOKEN".into(), "not-for-a-log".into())];
    let helper = HelperProcess::new("helper".into(), Vec::new(), env);

    let text = format!("{helper:?}");

    assert!(text.contains("STORE_TOKEN"), "{text}");
    assert!(!text.contains("not-for-a-log"), "{text}");
}

/// A helper that waits for the lock of the directory does nothing. The
/// temporary file may then be the one of the helper that holds the lock.
#[tokio::test]
async fn a_helper_that_reads_and_writes_nothing_for_the_stall_limit_is_ended() {
    let locked = Locked::new();
    let temporary = locked.temporary();
    fs::write(&temporary, b"of another helper").unwrap();
    let stuck = helper("child_that_merges").with_stall_limit(Duration::from_secs(1));

    let ended = tokio::time::timeout(Duration::from_secs(20), stuck.build(&locked.request)).await;

    let outcome = ended.expect("the build ends");
    let BuildOutcome::Failed { reason } = &outcome else {
        panic!("{outcome:?}");
    };
    assert!(reason.contains("no progress"), "{reason}");
    assert!(!locked.merged().exists());
    assert_eq!(fs::read(&temporary).unwrap(), b"of another helper");
}

#[tokio::test]
async fn a_helper_that_does_not_start_leaves_the_temporary_file() {
    let directory = tempfile::tempdir().unwrap();
    let request = request(directory.path());
    let temporary = directory.path().join(merged_temporary_name(&request.file));
    fs::write(&temporary, b"not of this attempt").unwrap();

    let outcome = absent().build(&request).await;

    let BuildOutcome::Failed { reason } = &outcome else {
        panic!("{outcome:?}");
    };
    assert!(reason.starts_with("cannot run the helper"), "{reason}");
    assert_eq!(fs::read(&temporary).unwrap(), b"not of this attempt");
}

/// The end is asked for and the open follows with no other task run between
/// them, so the task of the helper has not yet seen the end.
#[tokio::test]
async fn an_open_during_an_end_does_not_take_the_end_back() {
    let locked = Locked::new();
    let directory = locked.directory.path();
    let waiting = helper("child_that_merges");
    let mut build = Box::pin(waiting.build(&locked.request));
    let pid = started(&mut build, directory).await;
    let mut ended = Box::pin(end_helper(directory));
    tokio::select! {
        biased;
        () = &mut ended => panic!("the helper still runs"),
        () = std::future::ready(()) => {}
    }

    let opened = async {
        open_helper(directory).await;
        assert!(!Path::new(&format!("/proc/{pid}")).exists());
    };
    let both = async { tokio::join!(ended, opened) };
    tokio::time::timeout(Duration::from_secs(10), both)
        .await
        .expect("the helper is ended");

    let outcome = build.await;
    let BuildOutcome::Failed { reason } = &outcome else {
        panic!("{outcome:?}");
    };
    assert_eq!(reason, ENDED);
    drop(locked.lock);
    assert_built(&helper("child_that_merges").build(&locked.request).await);
}

/// The end has not run again since its helper was reaped when the folder is
/// opened and the next helper starts.
#[tokio::test]
async fn an_end_does_not_wait_for_a_helper_that_starts_after_an_open() {
    let locked = Locked::new();
    let directory = locked.directory.path();
    let waiting = helper("child_that_merges");
    let mut build = Box::pin(waiting.build(&locked.request));
    started(&mut build, directory).await;
    let mut ended = Box::pin(end_helper(directory));
    tokio::select! {
        biased;
        () = &mut ended => panic!("the helper still runs"),
        () = std::future::ready(()) => {}
    }
    let outcome = tokio::time::timeout(Duration::from_secs(10), build)
        .await
        .expect("the helper is ended");
    let BuildOutcome::Failed { reason } = &outcome else {
        panic!("{outcome:?}");
    };
    assert_eq!(reason, ENDED);

    open_helper(directory).await;
    let mut next = Box::pin(waiting.build(&locked.request));
    let pid = started(&mut next, directory).await;
    tokio::time::timeout(Duration::from_secs(10), ended)
        .await
        .expect("the end waits for no later helper");

    assert!(Path::new(&format!("/proc/{pid}")).exists());
    drop(locked.lock);
    assert_built(&next.await);
}

#[tokio::test]
async fn a_killed_helper_is_a_failed_build() {
    let locked = Locked::new();
    let helper = helper("child_that_merges");
    let mut build = Box::pin(helper.build(&locked.request));
    let pid = started(&mut build, locked.directory.path()).await;

    kill(Pid::from_raw(pid), Signal::SIGKILL).unwrap();

    let outcome = build.await;
    let BuildOutcome::Failed { reason } = &outcome else {
        panic!("{outcome:?}");
    };
    assert!(reason.contains("signal 9"), "{reason}");
}

#[tokio::test]
async fn a_helper_that_cannot_set_its_limit_builds_nothing() {
    let directory = tempfile::tempdir().unwrap();
    let request = request(directory.path());
    let too_high = MemoryLimit {
        base_bytes: 2 << 30,
        bytes_per_mapping: 0,
    };

    let outcome = helper("child_that_cannot_set_its_limit")
        .with_memory_limit(too_high)
        .build(&request)
        .await;

    let BuildOutcome::Failed { reason } = &outcome else {
        panic!("{outcome:?}");
    };
    assert!(reason.contains("cannot limit the memory"), "{reason}");
    assert!(!directory.path().join(&request.file).exists());
}

/// The thread that polls the build first ends while the helper works, as a
/// thread of a runtime may.
#[test]
fn a_helper_outlives_the_thread_that_asked_for_it() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let locked = Locked::new();
    let helper = helper("child_that_merges");
    let mut build = Box::pin(helper.build(&locked.request));
    std::thread::scope(|scope| {
        scope.spawn(|| {
            runtime.block_on(started(&mut build, locked.directory.path()));
        });
    });
    drop(locked.lock);
    assert_built(&runtime.block_on(build));
}

#[test]
fn a_run_of_unknown_mappings_gets_the_limit_of_the_longest_run() {
    let directory = tempfile::tempdir().unwrap();
    let mut run = request(directory.path()).run;
    let limit = MemoryLimit::default();
    assert_eq!(limit.bytes_for(&run), (128 << 20) + 4 * 440);
    // No run is given more than the longest one.
    run[1].mappings = Some(u64::MAX);
    assert_eq!(limit.bytes_for(&run), (128 << 20) + MOST_MAPPINGS * 440);
    run[1].mappings = None;
    assert_eq!(limit.bytes_for(&run), (128 << 20) + 2_000_000 * 440);
}

#[tokio::test]
async fn a_helper_gets_its_settings_and_no_other_environment() {
    let directory = tempfile::tempdir().unwrap();
    let request = request(directory.path());
    let mut helper = helper("child_that_reads_its_settings");
    helper.env = vec![(SETTING.into(), "4096".into())];

    assert_built(&helper.build(&request).await);
}

#[tokio::test]
async fn a_build_with_no_room_starts_no_helper_and_changes_nothing() {
    let directory = tempfile::tempdir().unwrap();
    let request = request(directory.path());
    // A start of this program would be a failed build.
    let absent = HelperProcess::new("/nonexistent".into(), Vec::new(), Vec::new());
    let ceiling = Room {
        reserve_bytes: 0,
        ceiling_bytes: Some(output_bound(&request.run) - 1),
    };
    let reserve = Room {
        reserve_bytes: u64::MAX,
        ceiling_bytes: None,
    };
    for room in [ceiling, reserve] {
        let outcome = absent.clone().with_room(room).build(&request).await;
        assert!(
            matches!(outcome, BuildOutcome::NoRoom { .. }),
            "{outcome:?}"
        );
    }
    let enough = Room {
        reserve_bytes: 0,
        ceiling_bytes: Some(output_bound(&request.run)),
    };
    let helper = helper("child_that_merges").with_room(enough);

    assert_built(&helper.build(&request).await);
}

#[tokio::test]
async fn a_helper_waits_for_the_one_before_it_in_the_directory() {
    let locked = Locked::new();
    let helper = helper("child_that_merges");
    let mut build = Box::pin(helper.build(&locked.request));
    let early = tokio::time::timeout(Duration::from_secs(1), &mut build).await;
    assert!(early.is_err(), "{early:?}");
    assert!(!locked.merged().exists());

    drop(locked.lock);

    assert_built(&build.await);
}

#[tokio::test]
async fn a_dropped_build_kills_its_helper() {
    let locked = Locked::new();
    let helper = helper("child_that_merges");
    let mut build = Box::pin(helper.build(&locked.request));
    let pid = started(&mut build, locked.directory.path()).await;

    drop(build);

    let dropped = tokio::time::Instant::now();
    while !has_ended(pid) {
        assert!(dropped.elapsed() < Duration::from_secs(10));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn an_ended_directory_has_no_helper_left_and_gets_none_until_it_is_opened() {
    let locked = Locked::new();
    let directory = locked.directory.path();
    let waiting = helper("child_that_merges");
    let mut build = Box::pin(waiting.build(&locked.request));
    let pid = started(&mut build, directory).await;
    // An open while it runs: it is still ended and waited for.
    tokio::time::timeout(Duration::from_secs(10), open_helper(directory))
        .await
        .expect("an open of an open directory waits for nothing");

    let ended = tokio::time::timeout(Duration::from_secs(10), end_helper(directory));
    ended.await.unwrap();

    // At once: the process is reaped, not only told.
    assert!(!Path::new(&format!("/proc/{pid}")).exists());
    assert!(matches!(build.await, BuildOutcome::Failed { .. }));
    drop(locked.lock);
    // A start of this program would be answered otherwise.
    let refused = absent().build(&locked.request).await;
    let BuildOutcome::Failed { reason } = &refused else {
        panic!("{refused:?}");
    };
    assert_eq!(reason, ENDED);
    open_helper(directory).await;
    assert_built(&helper("child_that_merges").build(&locked.request).await);
}

/// A dropped build leaves its temporary file, and the next helper removes it
/// before it writes.
#[tokio::test]
async fn a_left_temporary_file_counts_as_room_only_when_no_helper_can_write_it() {
    let directory = tempfile::tempdir().unwrap();
    let request = request(directory.path());
    let left = 32 << 10;
    let temporary = directory.path().join(merged_temporary_name(&request.file));
    fs::write(&temporary, vec![1; left]).unwrap();
    let short_of = |bytes: u64| {
        helper("child_that_merges").with_room(Room {
            reserve_bytes: 0,
            ceiling_bytes: Some(output_bound(&request.run) - bytes),
        })
    };

    let writer = fs::File::open(directory.path()).unwrap();
    writer.lock().unwrap();
    for (helper, held) in [
        (short_of(left as u64), true),
        (short_of(left as u64 + 1), false),
    ] {
        if !held {
            writer.unlock().unwrap();
        }
        let outcome = tokio::time::timeout(Duration::from_secs(20), helper.build(&request))
            .await
            .expect("no helper starts");
        assert!(
            matches!(outcome, BuildOutcome::NoRoom { .. }),
            "{outcome:?}"
        );
        assert_eq!(fs::read(&temporary).unwrap().len(), left);
    }

    assert_built(&short_of(left as u64).build(&request).await);
}

/// A process that another thread starts holds every descriptor until its
/// program begins, so a lock that ends only with a close can outlive the look.
#[test]
fn a_look_for_a_left_file_holds_no_lock_after_it_while_processes_start() {
    let directory = tempfile::tempdir().unwrap();
    let request = request(directory.path());
    let temporary = directory.path().join(merged_temporary_name(&request.file));
    fs::write(temporary, [1; 4096]).unwrap();
    let done = std::sync::atomic::AtomicBool::new(false);

    let missed = std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                while !done.load(std::sync::atomic::Ordering::Relaxed) {
                    std::process::Command::new("true").status().unwrap();
                }
            });
        }
        let missed = (0..20_000)
            .filter(|_| super::left_behind(&request) == 0)
            .count();
        done.store(true, std::sync::atomic::Ordering::Relaxed);
        missed
    });

    assert_eq!(missed, 0);
}

const NODE_DIRECTORY: &str = "PPLX_MERGE_TEST_NODE_DIRECTORY";

/// The starter of the next test: it builds, and is killed before the end.
#[test]
fn the_starter_that_is_killed() {
    let Some(directory) = std::env::var_os(NODE_DIRECTORY) else {
        return;
    };
    let directory = PathBuf::from(directory);
    let merged = Uuid::from_u128(9);
    // The layers are there already; only the request is made again.
    let request = BuildRequest {
        name_by_piece_list: false,
        under_stands_for: Vec::new(),
        stands_for: Vec::new(),
        run: ["1.layer", "2.layer"]
            .iter()
            .zip(1_u128..)
            .map(|(name, id)| SourceLayer {
                id: Uuid::from_u128(id),
                size: fs::metadata(directory.join(name)).unwrap().len(),
                mappings: Some(2),
                digest: None,
                file: Some((*name).to_owned()),
                key: None,
            })
            .collect(),
        directory,
        merged,
        file: merged_file_name(merged),
        under: None,
        least_gain: None,
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let outcome = runtime.block_on(helper("child_that_merges").build(&request));
    panic!("the build ended: {outcome:?}");
}

#[test]
fn a_helper_ends_when_the_process_that_started_it_is_killed() {
    let locked = Locked::new();
    let mut starter = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "helper_process::tests::the_starter_that_is_killed",
            "--exact",
        ])
        .env(NODE_DIRECTORY, locked.directory.path())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let until = |what: &mut dyn FnMut() -> bool| {
        let started = std::time::Instant::now();
        while !what() {
            assert!(started.elapsed() < Duration::from_secs(10));
            std::thread::sleep(Duration::from_millis(20));
        }
    };
    let mut pid = None;
    until(&mut || {
        pid = helper_of(locked.directory.path());
        pid.is_some()
    });
    // It waits for the lock only after its own look for the starter.
    until(&mut || waits_for_a_lock(pid.unwrap()));

    starter.kill().unwrap();
    starter.wait().unwrap();

    until(&mut || has_ended(pid.unwrap()));
}

/// Each worker's stack counts against the limit, and a default runtime has one
/// for each processor of the node.
#[tokio::test]
async fn a_default_runtime_of_the_helper_has_two_workers() {
    let directory = tempfile::tempdir().unwrap();
    let request = request(directory.path());
    let helper = helper("child_that_counts_its_workers");

    assert_built(&helper.build(&request).await);
}

#[tokio::test]
async fn a_build_keeps_4_gib_free_unless_the_caller_says_otherwise() {
    let directory = tempfile::tempdir().unwrap();
    let mut request = request(directory.path());
    let found = nix::sys::statvfs::statvfs(directory.path()).unwrap();
    #[allow(
        clippy::useless_conversion,
        reason = "the statvfs counts are narrower than u64 on some targets, which need the conversion"
    )]
    let free = u64::from(found.blocks_available()) * u64::from(found.fragment_size());
    // The merged file alone fits, with 2 GiB to spare.
    for layer in &mut request.run {
        layer.size = free.saturating_sub(2 << 30) / 2;
        layer.mappings = Some(1);
    }
    let absent = HelperProcess::new("/nonexistent".into(), Vec::new(), Vec::new());

    let outcome = absent.build(&request).await;

    assert!(
        matches!(outcome, BuildOutcome::NoRoom { .. }),
        "{outcome:?}"
    );
}

/// The pace that the caller sets reaches the helper, over the variables that
/// its `env` named.
#[tokio::test]
async fn a_helper_gets_the_pace_of_its_starter() {
    let directory = tempfile::tempdir().unwrap();
    let request = request(directory.path());
    let mut paced = helper("child_that_reads_its_pace");
    paced.env = vec![
        (READS_IN_FLIGHT_VAR.into(), "8".into()),
        (MIB_PER_SECOND_VAR.into(), "1".into()),
    ];

    let paced = paced.with_pace(Pace::new(3, 64).unwrap());

    assert_built(&paced.build(&request).await);
}

/// Space that a killed helper held past the end of its file is freed with the
/// file.
#[test]
fn space_held_past_the_end_of_a_left_file_counts_as_left_behind() {
    let directory = tempfile::tempdir().unwrap();
    let request = request(directory.path());
    let temporary = merged_temporary_name(&request.file);
    let left = fs::File::create(directory.path().join(temporary)).unwrap();
    nix::fcntl::fallocate(
        &left,
        nix::fcntl::FallocateFlags::FALLOC_FL_KEEP_SIZE,
        0,
        1 << 20,
    )
    .unwrap();

    assert!(super::left_behind(&request) >= 1 << 20);
}

/// Builds with a program that is not there, so only an answer that came with no
/// process started is not `Failed`.
async fn refused_without_a_helper(request: &BuildRequest) {
    let helper = HelperProcess::new("/nonexistent/helper".into(), Vec::new(), Vec::new())
        .with_room(NO_RESERVE);
    let outcome = helper.build(request).await;
    assert!(
        matches!(outcome, BuildOutcome::Unmergeable { .. }),
        "{outcome:?}"
    );
}

#[tokio::test]
async fn a_request_for_a_folder_whose_name_is_not_utf8_is_refused_for_good() {
    let parent = tempfile::tempdir().unwrap();
    let mut request = request(parent.path());
    request.directory = parent.path().join(OsStr::from_bytes(b"volume-\xff"));
    fs::create_dir(&request.directory).unwrap();
    refused_without_a_helper(&request).await;
}

#[tokio::test]
async fn a_request_over_4_mib_is_refused_for_good() {
    let directory = tempfile::tempdir().unwrap();
    let mut request = request(directory.path());
    request.run[0].key = Some("k".repeat(4 << 20));
    refused_without_a_helper(&request).await;
}

#[tokio::test]
async fn a_slow_helper_that_goes_on_is_not_ended_by_the_stall_limit() {
    let directory = tempfile::tempdir().unwrap();
    let request = request(directory.path());
    let slow = helper("child_that_goes_on_steadily").with_stall_limit(Duration::from_millis(600));

    let outcome = slow.build(&request).await;

    assert_built(&outcome);
}

static LOOKS_AT_THE_ROOM: AtomicUsize = AtomicUsize::new(0);

/// All is free at the start, and nothing after it.
fn room_that_runs_out(_: &Path) -> std::io::Result<u64> {
    let looks = LOOKS_AT_THE_ROOM.fetch_add(1, Ordering::SeqCst);
    Ok(if looks == 0 { u64::MAX } else { 0 })
}

#[tokio::test]
async fn a_build_whose_filesystem_runs_out_of_room_is_ended_as_no_room() {
    let directory = tempfile::tempdir().unwrap();
    let request = request(directory.path());
    let mut short = helper("child_that_never_ends_its_file");
    short.room.reserve_bytes = 1;
    short.free = room_that_runs_out;

    let ended = tokio::time::timeout(Duration::from_secs(20), short.build(&request)).await;

    let outcome = ended.expect("the build ends");
    assert!(
        matches!(outcome, BuildOutcome::NoRoom { .. }),
        "{outcome:?}"
    );
    assert!(!directory.path().join(&request.file).exists());
    let temporary = merged_temporary_name(&request.file);
    assert!(!directory.path().join(temporary).exists());
}

/// Ends the helpers of `end` while a build of `built` waits for the lock, and
/// gives the process of its helper, which must be reaped by then.
async fn ended_through(locked: &mut Locked, built: &Path, end: &Path, between: impl FnOnce()) {
    locked.request.directory = built.to_owned();
    let waiting = helper("child_that_merges");
    let mut build = Box::pin(waiting.build(&locked.request));
    let pid = started(&mut build, built).await;
    between();

    let ended = async {
        end_helper(end).await;
        assert!(!Path::new(&format!("/proc/{pid}")).exists());
    };
    let both = async { tokio::join!(ended, &mut build) };
    let ((), outcome) = tokio::time::timeout(Duration::from_secs(10), both)
        .await
        .expect("the helper is ended");

    let BuildOutcome::Failed { reason } = &outcome else {
        panic!("{outcome:?}");
    };
    assert_eq!(reason, ENDED);
}

/// The reason of a build that must be refused without a helper.
async fn refused_at(mut request: BuildRequest, directory: &Path) -> String {
    request.directory = directory.to_owned();
    // A start of this program would be answered otherwise.
    match absent().build(&request).await {
        BuildOutcome::Failed { reason } => reason,
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn a_link_and_the_folder_it_names_are_one_folder_for_an_end() {
    for built_through_the_link in [true, false] {
        let mut locked = Locked::new();
        let folder = locked.directory.path().to_owned();
        let links = tempfile::tempdir().unwrap();
        let link = links.path().join("volume");
        std::os::unix::fs::symlink(&folder, &link).unwrap();
        let (built, other) = if built_through_the_link {
            (&link, &folder)
        } else {
            (&folder, &link)
        };

        ended_through(&mut locked, built, other, || {}).await;

        assert_eq!(refused_at(locked.request.clone(), built).await, ENDED);
        assert_eq!(refused_at(locked.request.clone(), other).await, ENDED);
        open_helper(built).await;
        drop(locked.lock);
        locked.request.directory.clone_from(other);
        assert_built(&helper("child_that_merges").build(&locked.request).await);
    }
}

/// The path of a running helper no longer resolves: its link is removed, or
/// names another folder by now.
#[tokio::test]
async fn an_end_by_the_path_of_a_helper_ends_it_after_its_link_changed() {
    for other_folder in [None, Some(tempfile::tempdir().unwrap())] {
        let mut locked = Locked::new();
        let folder = locked.directory.path().to_owned();
        let links = tempfile::tempdir().unwrap();
        let link = links.path().join("volume");
        std::os::unix::fs::symlink(&folder, &link).unwrap();

        ended_through(&mut locked, &link, &link, || {
            fs::remove_file(&link).unwrap();
            if let Some(other) = &other_folder {
                std::os::unix::fs::symlink(other.path(), &link).unwrap();
            }
        })
        .await;

        // A path that is gone is refused before the gate is asked.
        if other_folder.is_some() {
            assert_eq!(refused_at(locked.request.clone(), &link).await, ENDED);
        }
        tokio::time::timeout(Duration::from_secs(10), open_helper(&link))
            .await
            .expect("every helper is reaped");
        // Neither the folder nor what the path names now stays ended.
        for directory in [&folder, &link] {
            let reason = refused_at(locked.request.clone(), directory).await;
            assert_ne!(reason, ENDED, "{}", directory.display());
        }
    }
}

/// The folder is not there at the end, and its path goes through a link, so
/// what it resolves to later is another spelling.
#[tokio::test]
async fn an_end_of_a_folder_that_is_not_there_holds_once_it_is() {
    let parent = tempfile::tempdir().unwrap();
    let mut request = request(parent.path());
    let (real, link) = (parent.path().join("real"), parent.path().join("link"));
    fs::create_dir(&real).unwrap();
    std::os::unix::fs::symlink(&real, &link).unwrap();
    let spelled = link.join("volume");

    end_helper(&spelled).await;
    fs::create_dir(&spelled).unwrap();

    assert_eq!(refused_at(request.clone(), &spelled).await, ENDED);
    open_helper(&spelled).await;
    request.directory = spelled;
    assert_ne!(refused_at(request.clone(), &request.directory).await, ENDED);
}

/// Whether there is a gate for the folder `directory`.
fn has_gate(directory: &Path) -> bool {
    super::gates()
        .running
        .contains_key(&directory.canonicalize().unwrap())
}

#[tokio::test]
async fn a_folder_keeps_a_gate_only_while_it_has_a_helper_or_is_ended() {
    let locked = Locked::new();
    let directory = locked.directory.path();
    let waiting = helper("child_that_merges");
    let mut build = Box::pin(waiting.build(&locked.request));
    started(&mut build, directory).await;
    assert!(has_gate(directory));

    drop(locked.lock);
    assert_built(&build.await);
    assert!(!has_gate(directory), "after a build");

    let outcome = absent().build(&locked.request).await;
    assert!(
        matches!(outcome, BuildOutcome::Failed { .. }),
        "{outcome:?}"
    );
    assert!(!has_gate(directory), "after a start that failed");

    // An end of a folder in which nothing runs makes none.
    end_helper(directory).await;
    assert!(!has_gate(directory), "while ended");
    open_helper(directory).await;
}

/// The place of a dropped build at the gate is free before its helper is
/// killed. The runtime of the first build is not driven after the drop, so its
/// helper stays for as long as the test says.
#[test]
fn no_helper_starts_while_one_of_a_dropped_build_is_not_reaped() {
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    let (first, second) = (runtime(), runtime());
    let (dropped, next) = (Locked::new(), Locked::new());
    drop(next.lock);
    let other = Locked::new();
    drop(other.lock);
    let waiting = helper("child_that_merges");
    let mut build = Box::pin(waiting.build(&dropped.request));
    let pid = first.block_on(started(&mut build, dropped.directory.path()));
    // A helper that runs for a build that is waited for holds up no other.
    let beside = second.block_on(async {
        tokio::time::timeout(Duration::from_secs(10), waiting.build(&other.request)).await
    });
    assert_built(&beside.expect("a second helper runs"));
    drop(build);

    let mut after = Box::pin(waiting.build(&next.request));
    let early = second
        .block_on(async { tokio::time::timeout(Duration::from_millis(600), &mut after).await });
    assert!(!has_ended(pid));
    assert!(early.is_err(), "a second helper ran: {early:?}");
    assert!(!next.directory.path().join(&next.request.file).exists());

    let outcome = std::thread::scope(|scope| {
        let after = scope.spawn(|| second.block_on(after));
        first.block_on(async {
            while !after.is_finished() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });
        after.join().unwrap()
    });
    assert_built(&outcome);
    assert!(has_ended(pid));
}

/// A volume folder behind a link, and a second folder with the same layers and
/// a temporary file of the same name, which no work of the first may touch.
struct Linked {
    locked: Locked,
    other: tempfile::TempDir,
    _links: tempfile::TempDir,
    link: PathBuf,
}

impl Linked {
    fn new() -> Self {
        let mut locked = Locked::new();
        let other = tempfile::tempdir().unwrap();
        for layer in ["1.layer", "2.layer"] {
            let from = locked.directory.path().join(layer);
            fs::copy(from, other.path().join(layer)).unwrap();
        }
        let links = tempfile::tempdir().unwrap();
        let link = links.path().join("volume");
        std::os::unix::fs::symlink(locked.directory.path(), &link).unwrap();
        locked.request.directory.clone_from(&link);
        let linked = Self {
            locked,
            other,
            _links: links,
            link,
        };
        fs::write(linked.others_temporary(), b"theirs").unwrap();
        linked
    }

    fn others_temporary(&self) -> PathBuf {
        let name = merged_temporary_name(&self.locked.request.file);
        self.other.path().join(name)
    }

    fn assert_other_untouched(&self) {
        assert_eq!(fs::read(self.others_temporary()).unwrap(), b"theirs");
        assert!(!self.other.path().join(&self.locked.request.file).exists());
    }
}

fn retarget(link: &Path, to: &Path) {
    fs::remove_file(link).unwrap();
    std::os::unix::fs::symlink(to, link).unwrap();
}

#[tokio::test]
async fn a_helper_stays_in_the_folder_it_locked_when_its_link_changes() {
    let linked = Linked::new();
    let waiting = helper("child_that_merges");
    let mut build = Box::pin(waiting.build(&linked.locked.request));
    let pid = started(&mut build, linked.locked.directory.path()).await;
    let asked = tokio::time::Instant::now();
    while !waits_for_a_lock(pid) {
        assert!(asked.elapsed() < Duration::from_secs(10));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    retarget(&linked.link, linked.other.path());
    linked.locked.lock.unlock().unwrap();

    assert_built(&build.await);
    assert!(linked.locked.merged().exists());
    linked.assert_other_untouched();
}

#[tokio::test]
async fn the_file_of_an_ended_helper_is_removed_from_its_own_folder_when_its_link_changes() {
    let linked = Linked::new();
    linked.locked.lock.unlock().unwrap();
    let held = helper("child_that_never_ends_its_file");
    let mut build = Box::pin(held.build(&linked.locked.request));
    let asked = tokio::time::Instant::now();
    while !linked.locked.temporary().exists() {
        assert!(asked.elapsed() < Duration::from_secs(10));
        let early = tokio::time::timeout(Duration::from_millis(20), &mut build).await;
        assert!(early.is_err(), "{early:?}");
    }

    retarget(&linked.link, linked.other.path());
    let both = async { tokio::join!(end_helper(linked.locked.directory.path()), build) };
    let ((), outcome) = tokio::time::timeout(Duration::from_secs(10), both)
        .await
        .expect("the helper is ended");

    assert!(
        matches!(outcome, BuildOutcome::Failed { .. }),
        "{outcome:?}"
    );
    assert!(!linked.locked.temporary().exists());
    linked.assert_other_untouched();
}

/// A link to change, the folder that it is to name, and the folder whose free
/// space was asked for.
static RETARGET: Mutex<Option<(PathBuf, PathBuf)>> = Mutex::new(None);
static ASKED_ROOM_OF: Mutex<Option<PathBuf>> = Mutex::new(None);

/// Changes the link after the build has resolved it, and before its helper is
/// let in.
fn room_and_a_changed_link(directory: &Path) -> std::io::Result<u64> {
    if let Some((link, to)) = RETARGET
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take()
    {
        *ASKED_ROOM_OF.lock().unwrap_or_else(PoisonError::into_inner) = Some(directory.to_owned());
        retarget(&link, &to);
    }
    Ok(u64::MAX)
}

#[tokio::test]
async fn a_link_that_changes_before_the_helper_is_let_in_moves_no_work() {
    // An end of either folder that the link names by then holds the build.
    for end_the_first in [true, false] {
        let linked = Linked::new();
        let first = linked.locked.directory.path();
        let ended = if end_the_first {
            first
        } else {
            linked.other.path()
        };
        end_helper(ended).await;
        let mut starter = absent();
        starter.free = room_and_a_changed_link;
        *RETARGET.lock().unwrap_or_else(PoisonError::into_inner) =
            Some((linked.link.clone(), linked.other.path().to_owned()));

        let outcome = starter.build(&linked.locked.request).await;

        let BuildOutcome::Failed { reason } = &outcome else {
            panic!("{outcome:?}");
        };
        assert_eq!(reason, ENDED, "the first folder ended: {end_the_first}");
        assert_eq!(
            ASKED_ROOM_OF
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take(),
            Some(first.canonicalize().unwrap())
        );
        open_helper(ended).await;
    }

    // With both open, the gate is that of the folder the build works in.
    let linked = Linked::new();
    let first = linked.locked.directory.path();
    let mut waiting = helper("child_that_merges");
    waiting.free = room_and_a_changed_link;
    *RETARGET.lock().unwrap_or_else(PoisonError::into_inner) =
        Some((linked.link.clone(), linked.other.path().to_owned()));
    let mut build = Box::pin(waiting.build(&linked.locked.request));
    let pid = started(&mut build, first).await;
    let both = async { tokio::join!(end_helper(first), build) };
    let ((), outcome) = tokio::time::timeout(Duration::from_secs(10), both)
        .await
        .expect("the helper is ended");
    assert!(!Path::new(&format!("/proc/{pid}")).exists());
    assert!(
        matches!(outcome, BuildOutcome::Failed { .. }),
        "{outcome:?}"
    );
    linked.assert_other_untouched();
}

#[tokio::test]
async fn a_folder_that_cannot_be_resolved_gets_no_helper() {
    let directory = tempfile::tempdir().unwrap();
    let request = request(directory.path());
    let reason = refused_at(request, &directory.path().join("absent")).await;
    assert!(
        reason.starts_with("cannot resolve the volume directory: "),
        "{reason}"
    );
}

/// Whether a start by `directory` is refused as ended.
async fn is_ended(request: &BuildRequest, directory: &Path) -> bool {
    refused_at(request.clone(), directory).await == ENDED
}

#[tokio::test]
async fn an_ended_path_stays_ended_when_its_link_changes() {
    let linked = Linked::new();
    let (link, request) = (linked.link.as_path(), &linked.locked.request);
    let (first, other) = (linked.locked.directory.path(), linked.other.path());
    end_helper(link).await;

    retarget(link, other);

    assert!(is_ended(request, link).await);
    assert!(is_ended(request, first).await);
    assert!(!is_ended(request, other).await);
    // Neither folder is the path that was ended.
    for directory in [other, first] {
        open_helper(directory).await;
        assert!(is_ended(request, link).await, "{}", directory.display());
    }
    assert!(is_ended(request, first).await);
    open_helper(link).await;
    assert!(!is_ended(request, link).await);
    assert!(!is_ended(request, first).await);
}

#[tokio::test]
async fn a_path_that_is_ended_after_its_link_changed_stays_ended_when_it_changes_again() {
    let mut linked = Linked::new();
    let (link, third) = (linked.link.clone(), tempfile::tempdir().unwrap());
    let first = linked.locked.directory.path().to_owned();
    let other = linked.other.path().to_owned();
    ended_through(&mut linked.locked, &link, &link, || retarget(&link, &other)).await;

    retarget(&link, third.path());

    let request = &linked.locked.request;
    for directory in [&link, &first, &other] {
        assert!(
            is_ended(request, directory).await,
            "{}",
            directory.display()
        );
    }
    open_helper(&link).await;
    for directory in [&link, &first, &other] {
        assert!(
            !is_ended(request, directory).await,
            "{}",
            directory.display()
        );
    }
}

#[tokio::test]
async fn a_path_that_only_started_a_helper_neither_holds_nor_lifts_an_end() {
    let mut linked = Linked::new();
    let link = linked.link.clone();
    let first = linked.locked.directory.path().to_owned();
    ended_through(&mut linked.locked, &link, &first, || {}).await;

    retarget(&link, linked.other.path());

    let request = &linked.locked.request;
    assert!(!is_ended(request, &link).await);
    open_helper(&link).await;
    assert!(is_ended(request, &first).await);
    open_helper(&first).await;
    assert!(!is_ended(request, &first).await);
}

/// Polls `work` once, and lets no other task run before that or after it.
async fn is_pending<F: Future>(work: &mut Pin<Box<F>>) -> bool {
    std::future::poll_fn(|context| Poll::Ready(work.as_mut().poll(context).is_pending())).await
}

#[tokio::test]
async fn an_open_does_not_lift_an_end_that_is_asked_after_it() {
    let locked = Locked::new();
    let directory = locked.directory.path();
    let waiting = helper("child_that_merges");
    let mut build = Box::pin(waiting.build(&locked.request));
    started(&mut build, directory).await;
    let mut first = Box::pin(end_helper(directory));
    let mut open = Box::pin(open_helper(directory));
    let mut second = Box::pin(end_helper(directory));
    // Each is asked, in this order, while the helper is not reaped.
    assert!(is_pending(&mut first).await);
    assert!(is_pending(&mut open).await);
    assert!(is_pending(&mut second).await);

    let all = async { tokio::join!(first, open, second, build) };
    tokio::time::timeout(Duration::from_secs(10), all)
        .await
        .expect("all end");

    assert!(is_ended(&locked.request, directory).await);
}

/// The runtime of a build ends while its helper is told to end.
#[test]
fn an_end_of_a_helper_of_a_runtime_that_is_gone_is_lifted() {
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    let (first, second) = (runtime(), runtime());
    let locked = Locked::new();
    let directory = locked.directory.path();
    let waiting = helper("child_that_merges");
    let mut build = Box::pin(waiting.build(&locked.request));
    first.block_on(async {
        started(&mut build, directory).await;
        let mut end = Box::pin(end_helper(directory));
        assert!(is_pending(&mut end).await);
    });
    drop(first);
    drop(build);

    second.block_on(async {
        tokio::time::timeout(Duration::from_secs(10), open_helper(directory))
            .await
            .expect("no helper is left");
        drop(locked.lock);
        assert_built(&waiting.build(&locked.request).await);
    });
}

/// The end was asked by a path through a link, when the folder was not there,
/// and the open by the path of the folder.
#[tokio::test]
async fn a_folder_that_was_not_there_is_opened_by_its_own_path() {
    let parent = tempfile::tempdir().unwrap();
    let request = request(parent.path());
    let (real, link) = (parent.path().join("real"), parent.path().join("link"));
    fs::create_dir(&real).unwrap();
    std::os::unix::fs::symlink(&real, &link).unwrap();
    let spelled = link.join("volume");
    end_helper(&spelled).await;
    fs::create_dir(&spelled).unwrap();

    open_helper(&real.join("volume")).await;

    assert!(!is_ended(&request, &spelled).await);
}

/// The path was ended while its link was gone, and the folder of its helper
/// was found by the spelling. The link then comes back to another folder.
#[tokio::test]
async fn an_open_of_the_new_target_of_an_ended_path_leaves_the_end() {
    let linked = Linked::new();
    let (link, request) = (linked.link.as_path(), &linked.locked.request);
    let (first, other) = (linked.locked.directory.path(), linked.other.path());
    let waiting = helper("child_that_merges");
    let mut build = Box::pin(waiting.build(request));
    started(&mut build, first).await;
    fs::remove_file(link).unwrap();
    tokio::time::timeout(Duration::from_secs(10), end_helper(link))
        .await
        .expect("the helper is ended");
    // Asked again when the path finds no folder.
    end_helper(link).await;
    std::os::unix::fs::symlink(other, link).unwrap();

    open_helper(other).await;

    assert!(is_ended(request, first).await);
    assert!(is_ended(request, link).await);
    assert!(!is_ended(request, other).await);

    open_helper(link).await;
    assert!(!is_ended(request, first).await);
    assert!(!is_ended(request, link).await);
}

/// A helper that did not start through a link leaves no tie of the link to
/// the folder of another helper.
#[tokio::test]
async fn a_path_whose_helper_did_not_start_is_not_tied_to_the_folder() {
    let linked = Linked::new();
    let (link, request) = (linked.link.as_path(), &linked.locked.request);
    let (first, other) = (linked.locked.directory.path(), linked.other.path());
    let direct = BuildRequest {
        directory: first.to_owned(),
        ..request.clone()
    };
    let waiting = helper("child_that_merges");
    let mut build = Box::pin(waiting.build(&direct));
    let pid = started(&mut build, first).await;
    let outcome = absent().build(request).await;
    let BuildOutcome::Failed { reason } = &outcome else {
        panic!("{outcome:?}");
    };
    assert!(reason.starts_with("cannot run the helper"), "{reason}");
    fs::remove_file(link).unwrap();
    std::os::unix::fs::symlink(linked.other.path(), link).unwrap();

    tokio::time::timeout(Duration::from_secs(10), end_helper(link))
        .await
        .expect("no helper is under the path");

    assert!(is_ended(request, link).await);
    assert!(is_ended(request, other).await);
    assert!(!is_ended(request, first).await);
    assert!(Path::new(&format!("/proc/{pid}")).exists());
    drop(linked.locked.lock);
    assert_built(&build.await);
}

/// A second helper through the same link does not start. The first still ties
/// the link to its folder.
#[tokio::test]
async fn a_path_stays_tied_to_the_folder_while_a_helper_of_it_runs() {
    let linked = Linked::new();
    let (link, request) = (linked.link.as_path(), &linked.locked.request);
    let waiting = helper("child_that_merges");
    let mut build = Box::pin(waiting.build(request));
    started(&mut build, linked.locked.directory.path()).await;
    let outcome = absent().build(request).await;
    let BuildOutcome::Failed { reason } = &outcome else {
        panic!("{outcome:?}");
    };
    assert!(reason.starts_with("cannot run the helper"), "{reason}");
    fs::remove_file(link).unwrap();
    std::os::unix::fs::symlink(linked.other.path(), link).unwrap();

    end_helper(link).await;

    let outcome = tokio::time::timeout(Duration::from_secs(10), build)
        .await
        .expect("the helper is ended");
    let BuildOutcome::Failed { reason } = &outcome else {
        panic!("{outcome:?}");
    };
    assert_eq!(reason, ENDED);
}
