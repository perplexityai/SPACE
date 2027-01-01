//! Tests that change what is of the whole process: its umask and its limit of
//! open files. Each runs in a process of its own. They are apart from the unit
//! tests, so that starting such a process holds no socket of another test open.

#![cfg(target_os = "linux")]
// An integration test is test code throughout, its helpers too.
#![expect(clippy::unwrap_used, reason = "a failed step fails the test")]

use std::fs::File;
use std::io::{ErrorKind, IoSlice, Write as _};
use std::os::fd::{AsFd as _, AsRawFd};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use nix::sys::socket::{ControlMessage, MsgFlags, sendmsg};
use pplx_space_disk_supervisor::control::{
    Answer, ControlHandler, Request, ServeOptions, TakeFiles, bind_control, call_with_files,
    serve_control, serve_files,
};
use tokio::io::AsyncReadExt as _;
use tokio::net::UnixStream;

fn marked(word: &str) -> File {
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(word.as_bytes()).unwrap();
    file
}

const LIMIT: Duration = Duration::from_secs(5);

/// Serves in `folder` for `uid`; counts the calls that reach the program and
/// answers each with its number of files.
fn serve(
    folder: &std::path::Path,
    uid: u32,
    limit: Duration,
) -> (std::path::PathBuf, Arc<AtomicUsize>) {
    let path = folder.join("hand.sock");
    let listener = bind_control(&path).unwrap();
    let taken = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&taken);
    let take: Arc<TakeFiles> = Arc::new(move |received| {
        count.fetch_add(1, Ordering::SeqCst);
        format!("{}\n", received.map_or(0, |call| call.files.len())).into_bytes()
    });
    tokio::spawn(serve_files(listener, uid, limit, take));
    (path, taken)
}

fn own_uid() -> u32 {
    rustix::process::getuid().as_raw()
}

/// Set in the process that runs one of these tests alone.
const ALONE: &str = "PPLX_SPACE_TEST_ALONE";

/// Runs the test `name` in a process of its own. The system does not hold root
/// to the limit on files in flight, so root runs it as another user.
fn alone(name: &str) {
    use std::os::unix::process::CommandExt as _;

    // Reached through `/proc`, whatever the folders above the binary allow.
    let mut command = std::process::Command::new("/proc/self/exe");
    command.args([name, "--exact"]).env(ALONE, "1");
    if rustix::process::geteuid().is_root() {
        // That user may be kept out of the temporary directory of root.
        command.uid(65534).gid(65534).env("TMPDIR", "/tmp");
    }
    let ran = command.output().unwrap();
    let said = String::from_utf8_lossy(&ran.stdout);
    assert!(
        ran.status.success() && said.contains("test result: ok. 1 passed;"),
        "{name} alone: {}\n{said}\n{}",
        ran.status,
        String::from_utf8_lossy(&ran.stderr)
    );
}

/// The descriptors that this process has open.
fn open_files() -> u64 {
    std::fs::read_dir("/proc/self/fd").unwrap().count() as u64
}

/// How many more files the process can open now.
fn can_open(most: usize) -> usize {
    let file = marked("one");
    let taken: Vec<_> = std::iter::from_fn(|| file.try_clone().ok())
        .take(most)
        .collect();
    taken.len()
}

/// Lowers the limit of open files to `more` than are open now.
fn leave_room_for(more: u64) {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

    let limit = Rlimit {
        current: Some(open_files() + more),
        ..getrlimit(Resource::Nofile)
    };
    setrlimit(Resource::Nofile, limit).unwrap();
}

/// A peer that has sent `count` files and not the end of its line.
async fn stalled(path: &std::path::Path, count: usize) -> UnixStream {
    let stream = UnixStream::connect(path).await.unwrap();
    let file = marked("one");
    let files = vec![file.as_fd(); count];
    stream.writable().await.unwrap();
    let descriptors: Vec<_> = files.iter().map(AsRawFd::as_raw_fd).collect();
    sendmsg::<()>(
        stream.as_raw_fd(),
        &[IoSlice::new(b"{")],
        &[ControlMessage::ScmRights(&descriptors)],
        MsgFlags::empty(),
        None,
    )
    .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    stream
}

/// The peers together cannot take the descriptors that the rest of the
/// process needs, and a refused peer leaves the others served.
#[tokio::test]
async fn files_of_many_peers_leave_room_for_the_process() {
    if std::env::var_os(ALONE).is_none() {
        return alone("files_of_many_peers_leave_room_for_the_process");
    }
    let folder = tempfile::tempdir().unwrap();
    let (path, taken) = serve(folder.path(), own_uid(), LIMIT);
    leave_room_for(360);
    let first = stalled(&path, 200).await;
    // These still fit under the limit, with nothing to spare for the rest.
    let second = stalled(&path, 140).await;
    assert_eq!(can_open(32), 32, "no room is left");
    // The second peer did not fit, and was answered as one with no files.
    assert_eq!(taken.load(Ordering::SeqCst), 1);
    let file = marked("one");
    let answer = call_with_files(&path, None, b"{}\n", &[file.as_fd()], LIMIT).await;
    assert_eq!(answer.unwrap(), b"1\n");
    drop((first, second));
}

/// With no descriptor left for a new peer the listener stays, and takes the
/// peer once there is one.
#[tokio::test]
async fn a_server_with_no_descriptor_left_takes_the_peer_later() {
    if std::env::var_os(ALONE).is_none() {
        return alone("a_server_with_no_descriptor_left_takes_the_peer_later");
    }
    let folder = tempfile::tempdir().unwrap();
    let (files, _taken) = serve(folder.path(), own_uid(), LIMIT);
    let control = folder.path().join("c.sock");
    let listener = bind_control(&control).unwrap();
    let options = ServeOptions::new(own_uid());
    let serving = tokio::spawn(serve_control(listener, Arc::new(Ends), options));
    // Both calls are in the backlogs before the process has no descriptor.
    let mut peers: Vec<_> = [
        (&files, &b"{}\n"[..]),
        (&control, b"{\"version\":1,\"verb\":\"stop\"}\n"),
    ]
    .into_iter()
    .map(|(path, line)| {
        let mut peer = std::os::unix::net::UnixStream::connect(path).unwrap();
        std::io::Write::write_all(&mut peer, line).unwrap();
        peer.shutdown(std::net::Shutdown::Write).unwrap();
        peer.set_nonblocking(true).unwrap();
        UnixStream::from_std(peer).unwrap()
    })
    .collect();
    leave_room_for(8);
    let file = marked("one");
    let taken: Vec<_> = std::iter::from_fn(|| file.try_clone().ok()).collect();
    tokio::time::sleep(Duration::from_millis(50)).await;
    drop(taken);
    for peer in &mut peers {
        let mut answer = String::new();
        let read = tokio::time::timeout(LIMIT, peer.read_to_string(&mut answer));
        read.await.unwrap().unwrap();
        assert!(!answer.is_empty());
    }
    serving.await.unwrap().unwrap();
}

/// Answers a stop and nothing else.
struct Ends;

#[async_trait::async_trait]
impl ControlHandler for Ends {
    async fn handle(&self, _: Request) -> Answer {
        Answer::Stopped
    }
}

/// The mode comes with the bind, so a umask can narrow it: that is said, not
/// passed over. A process of its own, as the umask is of the whole process.
#[test]
fn bind_control_says_that_a_umask_took_a_bit_of_the_mode() {
    if std::env::var_os(ALONE).is_none() {
        return alone("bind_control_says_that_a_umask_took_a_bit_of_the_mode");
    }
    let temp = tempfile::tempdir().unwrap();
    rustix::process::umask(rustix::fs::Mode::WUSR);
    let mut runtime = tokio::runtime::Builder::new_current_thread();
    let runtime = runtime.enable_all().build().unwrap();
    let bound = runtime.block_on(async { bind_control(&temp.path().join("c.sock")).map(drop) });
    let bound = bound.map_err(|error| error.kind());
    assert_eq!(bound, Err(ErrorKind::PermissionDenied));
}
