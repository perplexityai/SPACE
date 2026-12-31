use std::fs::File;
use std::io::{Read as _, Seek as _, Write as _};
use std::os::fd::{AsFd as _, BorrowedFd, OwnedFd};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::UnixStream;

use crate::control::{
    Answer, ControlError, ControlHandler, Request, ServeOptions, bind_control, serve_control,
};

use super::{
    FilesError, MAX_FILES, MAX_FILES_PER_SEND, TakeFiles, call_with_files, receive_end,
    receive_line, send_with_files, serve_files,
};

fn marked(word: &str) -> File {
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(word.as_bytes()).unwrap();
    file
}

fn word_of(file: OwnedFd) -> String {
    let mut file = File::from(file);
    file.rewind().unwrap();
    let mut word = String::new();
    file.read_to_string(&mut word).unwrap();
    word
}

#[tokio::test]
async fn files_of_two_messages_arrive_in_their_order() {
    let (mut send, receive) = UnixStream::pair().unwrap();
    let (first, filler, later, last) = (
        marked("first"),
        marked("-"),
        marked("later"),
        marked("last"),
    );
    let mut files: Vec<BorrowedFd<'_>> = vec![filler.as_fd(); 300];
    files[0] = first.as_fd();
    files[253] = later.as_fd();
    files[299] = last.as_fd();

    send_with_files(&mut send, b"{\"files\":300}\n", &files)
        .await
        .unwrap();
    let mut received = receive_line(&receive).await.unwrap();
    receive_end(&receive).await.unwrap();

    assert_eq!(received.line, b"{\"files\":300}\n");
    assert_eq!(received.files.len(), 300);
    assert_eq!(word_of(received.files.remove(299)), "last");
    assert_eq!(word_of(received.files.remove(253)), "later");
    assert_eq!(word_of(received.files.remove(0)), "first");
}

#[tokio::test]
async fn a_long_line_arrives_whole_with_its_files() {
    let (mut send, receive) = UnixStream::pair().unwrap();
    let file = marked("one");
    let mut line = vec![b'x'; 60 * 1024];
    line.push(b'\n');

    let files = [file.as_fd()];
    let (sent, received) = tokio::join!(
        send_with_files(&mut send, &line, &files),
        receive_line(&receive)
    );
    sent.unwrap();
    let received = received.unwrap();
    receive_end(&receive).await.unwrap();

    assert_eq!(received.line, line);
    assert_eq!(received.files.len(), 1);
}

/// Sends a pipe's writing end with `line`, lets the receiver refuse, and
/// says whether the receiver closed its copy.
async fn refused(line: &[u8], then: &[u8]) -> (FilesError, bool) {
    let (mut send, receive) = UnixStream::pair().unwrap();
    let (read, write) = std::io::pipe().unwrap();
    let files = [write.as_fd()];
    let mut space = [std::mem::MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut control = rustix::net::SendAncillaryBuffer::new(&mut space);
    assert!(control.push(rustix::net::SendAncillaryMessage::ScmRights(&files)));
    send.writable().await.unwrap();
    rustix::net::sendmsg(
        &send,
        &[std::io::IoSlice::new(line)],
        &mut control,
        rustix::net::SendFlags::NOSIGNAL,
    )
    .unwrap();
    send.write_all(then).await.unwrap();
    send.shutdown().await.unwrap();
    let error = match receive_line(&receive).await {
        Ok(received) => {
            let error = receive_end(&receive).await.unwrap_err();
            drop(received);
            error
        }
        Err(error) => error,
    };
    drop(write);
    // With no writer left the read ends; a copy that is still open would
    // leave it waiting. A process that another test starts holds one until it
    // runs its own program, so the end is waited for.
    let mut read = tokio::net::unix::pipe::Receiver::from_owned_fd(read.into()).unwrap();
    let end = tokio::time::timeout(LIMIT, read.read(&mut [0; 1])).await;
    let closed = matches!(end, Ok(Ok(0)));
    (error, closed)
}

#[tokio::test]
async fn an_unfinished_line_is_refused_and_its_file_closed() {
    let (error, closed) = refused(b"{\"files\":1", b"").await;
    assert!(matches!(error, FilesError::Unfinished), "{error}");
    assert!(closed);
}

#[tokio::test]
async fn bytes_after_the_line_are_refused_and_the_file_closed() {
    let (error, closed) = refused(b"{}\nx", b"").await;
    assert!(matches!(error, FilesError::AfterLine), "{error}");
    assert!(closed);
    let (error, closed) = refused(b"{}\n", b"x").await;
    assert!(matches!(error, FilesError::AfterLine), "{error}");
    assert!(closed);
}

#[tokio::test]
async fn a_call_with_too_many_files_is_not_sent() {
    let (mut send, receive) = UnixStream::pair().unwrap();
    let file = marked("one");
    let files = vec![file.as_fd(); MAX_FILES + 1];
    let error = send_with_files(&mut send, b"{}\n", &files)
        .await
        .unwrap_err();
    assert!(matches!(error, FilesError::TooManyFiles), "{error}");
    assert_nothing_arrived(send, receive).await;
}

#[tokio::test]
async fn a_line_that_cannot_carry_its_files_is_not_sent() {
    let (mut send, receive) = UnixStream::pair().unwrap();
    let file = marked("one");
    let files = vec![file.as_fd(); 300];
    for line in [&b"\n"[..], &b"{}"[..], &b"{}\n{}\n"[..]] {
        let error = send_with_files(&mut send, line, &files).await.unwrap_err();
        assert!(matches!(error, FilesError::BadLine), "{error}");
    }
    assert_nothing_arrived(send, receive).await;
}

async fn assert_nothing_arrived(send: UnixStream, mut receive: UnixStream) {
    drop(send);
    let mut bytes = Vec::new();
    receive.read_to_end(&mut bytes).await.unwrap();
    assert!(bytes.is_empty(), "{bytes:?}");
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

#[tokio::test]
async fn a_call_with_files_is_answered() {
    let folder = tempfile::tempdir().unwrap();
    let (path, taken) = serve(folder.path(), own_uid(), LIMIT);
    let file = marked("one");
    let files = [file.as_fd(), file.as_fd()];
    let answer = call_with_files(&path, None, b"{}\n", &files, LIMIT).await;
    assert_eq!(answer.unwrap(), b"2\n");
    assert_eq!(taken.load(Ordering::SeqCst), 1);
}

/// The server waits for a request here, so no answer comes to wait for.
#[tokio::test]
async fn a_call_that_cannot_be_sent_fails_without_an_answer() {
    let folder = tempfile::tempdir().unwrap();
    let (path, _taken) = serve(folder.path(), own_uid(), Duration::MAX);
    let answer = call_with_files(&path, None, b"{}", &[], LIMIT).await;
    let Err(ControlError::Io(error)) = &answer else {
        panic!("{answer:?}");
    };
    let cause = error.get_ref().and_then(|cause| cause.downcast_ref());
    assert!(matches!(cause, Some(FilesError::BadLine)), "{error}");
}

#[tokio::test]
async fn a_peer_of_another_user_reaches_nothing() {
    let folder = tempfile::tempdir().unwrap();
    let (path, taken) = serve(folder.path(), own_uid() + 1, LIMIT);
    let answer = call_with_files(&path, None, b"{}\n", &[], LIMIT).await;
    assert!(
        matches!(answer, Err(ControlError::Closed | ControlError::Io(_))),
        "{answer:?}"
    );
    assert_eq!(taken.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_sender_that_does_not_end_reaches_nothing() {
    let folder = tempfile::tempdir().unwrap();
    let (path, taken) = serve(folder.path(), own_uid(), Duration::from_millis(100));
    let mut stream = UnixStream::connect(&path).await.unwrap();
    stream.write_all(b"{}\n").await.unwrap();
    let mut answer = Vec::new();
    tokio::io::AsyncReadExt::read_to_end(&mut stream, &mut answer)
        .await
        .unwrap();
    assert!(answer.is_empty());
    assert_eq!(taken.load(Ordering::SeqCst), 0);
}

/// Set in the process that may lower its limit of open files.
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

/// The kernel refuses more files once those in flight pass the limit on open
/// files, here after the first message. The socket stays open and the server
/// waits for the rest, so no answer is to be waited for.
#[tokio::test]
async fn a_send_that_fails_between_messages_ends_the_call() {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

    if std::env::var_os(ALONE).is_none() {
        return alone("control::files::tests::a_send_that_fails_between_messages_ends_the_call");
    }
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("hand.sock");
    let listener = bind_control(&path).unwrap();
    let file = marked("one");
    let files = vec![file.as_fd(); MAX_FILES_PER_SEND + 1];
    let limit = Rlimit {
        current: Some(MAX_FILES_PER_SEND as u64 - 1),
        ..getrlimit(Resource::Nofile)
    };
    setrlimit(Resource::Nofile, limit).unwrap();

    // The count in flight is of the whole user: another process of it can have
    // the first message refused too. Such a call is made again.
    for _ in 0..100 {
        let answer = call_with_files(&path, None, b"{}\n", &files, LIMIT).await;
        let (mut server, _) = listener.accept().await.unwrap();
        let mut arrived = Vec::new();
        server.read_to_end(&mut arrived).await.unwrap();
        if arrived.is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
            continue;
        }
        assert_eq!(arrived, b"{", "the first message and no more");
        assert!(
            matches!(&answer, Err(ControlError::Io(error))
                if error.raw_os_error() == Some(nix::libc::ETOOMANYREFS)),
            "{answer:?}"
        );
        return;
    }
    panic!("the first message was never sent");
}

#[tokio::test]
async fn a_call_that_ends_after_the_limit_reaches_nothing() {
    let folder = tempfile::tempdir().unwrap();
    let limit = Duration::from_millis(50);
    let (path, taken) = serve(folder.path(), own_uid(), limit);
    let mut stream = std::os::unix::net::UnixStream::connect(&path).unwrap();
    // The peer is taken and waits for its line.
    tokio::time::sleep(limit / 5).await;
    std::thread::sleep(limit * 2);
    std::io::Write::write_all(&mut stream, b"{}\n").unwrap();
    stream.shutdown(std::net::Shutdown::Write).unwrap();
    stream.set_nonblocking(true).unwrap();
    let mut stream = UnixStream::from_std(stream).unwrap();
    let mut answer = Vec::new();
    let _ = stream.read_to_end(&mut answer).await;
    assert!(answer.is_empty(), "{answer:?}");
    assert_eq!(taken.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn no_file_is_sent_once_the_limit_has_passed() {
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("hand.sock");
    let listener = bind_control(&path).unwrap();
    let limit = Duration::from_millis(50);
    let slow = move |_: &std::path::Path, _| {
        std::thread::sleep(limit * 2);
        true
    };
    let got = call_with_files(&path, Some(&slow), b"{}\n", &[], limit).await;
    assert!(matches!(got, Err(ControlError::TimedOut)), "{got:?}");
    let (mut server, _) = listener.accept().await.unwrap();
    let mut sent = Vec::new();
    server.read_to_end(&mut sent).await.unwrap();
    assert!(sent.is_empty(), "{sent:?}");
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
    super::send_once(&stream, b"{", &files).unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    stream
}

/// The peers together cannot take the descriptors that the rest of the
/// process needs, and a refused peer leaves the others served.
#[tokio::test]
async fn files_of_many_peers_leave_room_for_the_process() {
    if std::env::var_os(ALONE).is_none() {
        return alone("control::files::tests::files_of_many_peers_leave_room_for_the_process");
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
        return alone(
            "control::files::tests::a_server_with_no_descriptor_left_takes_the_peer_later",
        );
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
