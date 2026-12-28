use std::{
    cell::{Cell, RefCell},
    env, fs,
    os::unix::process::ExitStatusExt as _,
    path::{Path, PathBuf},
    process::Command,
    thread,
    time::{Duration, Instant},
};

use nix::{sys::signal::kill, unistd::Pid};
use tempfile::TempDir;

use super::*;

const HELPER_DIR: &str = "SPACE_DISK_MKFS_TEST_HELPER_DIR";

/// A tool from e2fsprogs. Bazel puts the hermetic ones on `PATH`.
pub(crate) fn tool(name: &str) -> PathBuf {
    env::split_paths(&env::var_os("PATH").unwrap_or_default())
        .chain(["/usr/sbin".into(), "/sbin".into()])
        .map(|dir| dir.join(name))
        .find(|path| path.exists())
        .unwrap_or_else(|| panic!("{name} from e2fsprogs must be on PATH for this test"))
}

/// A shell script that stands in for a tool. It is written by another process,
/// so that no test thread holds it open for writing when it is started.
pub(crate) fn stand_in(dir: &Path, name: &str, body: &str) -> PathBuf {
    let path = dir.join(name);
    let status = Command::new("/bin/sh")
        .args([
            "-c",
            r##"printf '#!/bin/sh\n%s\n' "$2" > "$1" && chmod 755 "$1""##,
        ])
        .arg("sh")
        .arg(&path)
        .arg(body)
        .status()
        .unwrap();
    assert!(status.success());
    path
}

/// A stand-in that writes its process id to `pid` and then sleeps.
pub(crate) fn sleeper(dir: &Path, seconds: u32) -> (PathBuf, PathBuf) {
    let pid = dir.join("pid");
    let body = format!(
        "echo $$ > '{0}.new' && mv '{0}.new' '{0}'\nPATH=/usr/bin:/bin exec sleep {seconds}",
        pid.display()
    );
    (stand_in(dir, "sleeper", &body), pid)
}

pub(crate) fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        thread::sleep(Duration::from_millis(10));
    }
}

/// The state letter of a process, or `None` once it has been reaped.
pub(crate) fn state(pid_file: &Path) -> Option<char> {
    let pid = fs::read_to_string(pid_file).unwrap();
    let stat = fs::read_to_string(format!("/proc/{}/stat", pid.trim())).ok()?;
    stat.rsplit_once(") ")?.1.chars().next()
}

type AtTheLook = Box<dyn FnOnce(u32)>;

thread_local! {
    static AT_THE_LOOK: RefCell<Option<AtTheLook>> = const { RefCell::new(None) };
}

thread_local! {
    static AHEAD: Cell<Duration> = const { Cell::new(Duration::ZERO) };
}

thread_local! {
    static HELD: Cell<Option<Instant>> = const { Cell::new(None) };
}

/// Where this thread's deadline clock stands still, if it does.
pub(super) fn held() -> Option<Instant> {
    HELD.get()
}

thread_local! {
    static HELD_MONOTONIC: Cell<Option<Duration>> = const { Cell::new(None) };
}

/// What [`super::monotonic`] read when this thread's clock was stopped.
pub(super) fn held_monotonic() -> Option<Duration> {
    HELD_MONOTONIC.get()
}

/// Stops this thread's deadline clock, so that a test can compare what is left
/// of a limit exactly.
pub(crate) fn hold_clock() {
    HELD.set(Some(Instant::now()));
    HELD_MONOTONIC.set(Some(super::system_monotonic().unwrap()));
}

/// How far this thread's deadline clock was moved on.
pub(super) fn ahead() -> Duration {
    AHEAD.get()
}

/// Moves this thread's deadline clock on to `at`, unless it is there already.
pub(crate) fn move_clock_to(at: Instant) {
    AHEAD.set(AHEAD.get() + at.saturating_duration_since(now()));
}

/// Runs what a test set for the next look of its own thread at a tool.
pub(super) fn at_the_look(pid: u32) {
    if let Some(hook) = AT_THE_LOOK.take() {
        hook(pid);
    }
}

fn device() -> fs::File {
    tempfile::tempfile().unwrap()
}

#[test]
fn a_tool_past_its_deadline_is_killed_and_reaped() {
    let dir = TempDir::new().unwrap();
    let (program, pid) = sleeper(dir.path(), 30);
    let started = Instant::now();

    let ended = run(
        &program,
        &[],
        &device(),
        started + Duration::from_secs(2),
        Child::kill,
    )
    .unwrap();

    assert!(matches!(ended, Ended::TimedOut));
    assert!(started.elapsed() < Duration::from_secs(10));
    assert_eq!(state(&pid), None);
}

#[test]
fn the_output_of_a_failed_tool_is_kept_up_to_a_limit() {
    let dir = TempDir::new().unwrap();
    let program = stand_in(
        dir.path(),
        "loud",
        "echo from-stdout\necho from-stderr >&2\nPATH=/usr/bin:/bin head -c 100000 /dev/zero | \
         PATH=/usr/bin:/bin tr '\\0' x\nexit 3",
    );

    let ended = run(
        &program,
        &[],
        &device(),
        Instant::now() + Duration::from_secs(20),
        Child::kill,
    )
    .unwrap();

    let Ended::Exited { status, output } = ended else {
        panic!("{ended:?}");
    };
    assert_eq!(status.code(), Some(3));
    assert!(output.starts_with("from-stdout\nfrom-stderr\n"));
    assert!(output.len() <= OUTPUT_LIMIT);
}

#[test]
fn a_tool_that_writes_more_than_the_pipe_holds_does_not_block() {
    let dir = TempDir::new().unwrap();
    let program = stand_in(
        dir.path(),
        "very-loud",
        "PATH=/usr/bin:/bin head -c 4000000 /dev/zero\necho done",
    );

    let ended = run(
        &program,
        &[],
        &device(),
        Instant::now() + Duration::from_secs(60),
        Child::kill,
    )
    .unwrap();

    let Ended::Exited { status, .. } = ended else {
        panic!("{ended:?}");
    };
    assert_eq!((status.code(), status.signal()), (Some(0), None));
}

#[test]
fn what_a_tool_wrote_just_before_it_was_seen_to_end_is_kept() {
    let dir = TempDir::new().unwrap();
    let go = dir.path().join("go");
    let program = stand_in(
        dir.path(),
        "late",
        &format!(
            "PATH=/usr/bin:/bin\nn=0\n\
             while [ ! -e '{}' ] && [ $n -lt 6000 ]; do sleep 0.01; n=$((n+1)); done\n\
             echo last words\nexit 3",
            go.display()
        ),
    );
    // The tool writes and ends between what the thread did last and its look.
    AT_THE_LOOK.set(Some(Box::new(move |pid| {
        fs::write(go, "").unwrap();
        let stat = format!("/proc/{pid}/stat");
        wait_for("the tool to end", || {
            let stat = fs::read_to_string(&stat).unwrap();
            stat.rsplit_once(") ").unwrap().1.starts_with('Z')
        });
    })));

    let ended = run(
        &program,
        &[],
        &device(),
        Instant::now() + Duration::from_secs(60),
        Child::kill,
    )
    .unwrap();

    assert!(AT_THE_LOOK.take().is_none(), "the hook did not run");
    let Ended::Exited { status, output } = ended else {
        panic!("{ended:?}");
    };
    assert_eq!(status.code(), Some(3));
    assert_eq!(output, "last words");
}

#[test]
fn a_process_left_behind_with_the_pipe_does_not_delay_the_answer() {
    // One that is silent, and one that never stops writing.
    for left_behind in ["sleep 60", "yes"] {
        let dir = TempDir::new().unwrap();
        let pid = dir.path().join("pid");
        let program = stand_in(
            dir.path(),
            "leaves",
            &format!(
                "echo said\nPATH=/usr/bin:/bin {left_behind} &\necho $! > '{}'\nexit 3",
                pid.display()
            ),
        );
        let started = Instant::now();

        let ended = run(
            &program,
            &[],
            &device(),
            started + Duration::from_secs(60),
            Child::kill,
        )
        .unwrap();

        let answered = started.elapsed();
        let left: i32 = fs::read_to_string(&pid).unwrap().trim().parse().unwrap();
        // The one that writes is gone by itself once the pipe is closed.
        let _ = kill(Pid::from_raw(left), Signal::SIGKILL);
        assert!(answered < Duration::from_secs(20), "{answered:?}");
        let Ended::Exited { status, output } = ended else {
            panic!("{ended:?}");
        };
        assert_eq!(status.code(), Some(3));
        assert!(output.starts_with("said"), "{output:?}");
    }
}

#[test]
fn a_child_whose_parent_is_already_gone_does_not_start() {
    let mut command = Command::new("/bin/true");
    die_with_parent(&mut command, std::process::id().wrapping_add(1));

    let error = command.spawn().expect_err("the parent does not match");

    assert_eq!(error.raw_os_error(), Some(libc::ESRCH));
}

/// Does nothing in a normal run. The test below starts it as its own process.
#[test]
fn helper_process_that_runs_a_tool() {
    let Some(dir) = env::var_os(HELPER_DIR) else {
        return;
    };
    let (program, _) = sleeper(Path::new(&dir), 60);
    run(
        &program,
        &[],
        &device(),
        Instant::now() + Duration::from_secs(60),
        Child::kill,
    )
    .unwrap();
}

#[test]
fn a_tool_dies_when_the_process_that_runs_it_is_killed() {
    let dir = TempDir::new().unwrap();
    let pid = dir.path().join("pid");
    let mut helper = Command::new(env::current_exe().unwrap())
        .args(["child::tests::helper_process_that_runs_a_tool", "--exact"])
        .env(HELPER_DIR, dir.path())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    wait_for("the tool to start", || pid.exists());
    assert!(!matches!(state(&pid), None | Some('Z')));

    helper.kill().unwrap();
    helper.wait().unwrap();

    // Its new parent may leave it unreaped for a while.
    wait_for("the tool to die", || {
        matches!(state(&pid), None | Some('Z'))
    });
}

#[test]
fn a_tool_is_killed_and_reaped_when_the_run_panics() {
    let dir = TempDir::new().unwrap();
    let (program, pid) = sleeper(dir.path(), 30);

    let ran = thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(2);
        run(&program, &[], &device(), deadline, |_| {
            panic!("the kill fails in the worst way")
        })
    });

    ran.join().unwrap_err();
    assert_eq!(state(&pid), None);
}
