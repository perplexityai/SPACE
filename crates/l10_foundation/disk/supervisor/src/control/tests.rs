use std::io::{ErrorKind, IoSlice};
use std::os::fd::AsRawFd as _;
use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _, symlink};
use std::path::PathBuf;
use std::sync::Arc;

use nix::errno::Errno;
use nix::sys::socket::{ControlMessage, MsgFlags, sendmsg};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::*;
use pplx_space_disk_record::WriteFile;

/// The user of the test process.
fn own_uid() -> u32 {
    let (stream, _) = UnixStream::pair().unwrap();
    stream.peer_cred().unwrap().uid()
}

/// A limit that no test reaches.
const LONG: Duration = Duration::from_secs(20);

struct Says(Health);

/// What [`Says`] tells a witness.
const SEEN: Witnessed = Witnessed {
    data: Some(FileId { dev: 1, ino: 2 }),
    index: Some(FileId { dev: 1, ino: 3 }),
    flush_failed: Some(false),
    kept_data: None,
    kept_index: None,
    server_start: None,
};

#[async_trait]
impl ControlHandler for Says {
    async fn handle(&self, request: Request) -> Answer {
        match request {
            Request::Health => Answer::Health(self.0.clone()),
            Request::Stop => Answer::Stopped,
            Request::Rest => Answer::HoldsWrites,
            Request::EndReads => Answer::ReadsEnded,
            Request::Witness => Answer::Witness(SEEN),
            Request::StoreReadsWaiting
            | Request::FailWaitingReads
            | Request::SealHold(_)
            | Request::SealSwitch(_)
            | Request::SealGoOn(_)
            | Request::HoldWrites { .. } => Answer::Refused(Refusal::UnknownVerb),
        }
    }
}

fn health(phase: MgrPhase) -> Health {
    Health {
        phase,
        device_id: 7,
        owner_tag: 9,
        oldest_request_age_ms: None,
        block: None,
        mappings: None,
        chain_layers: None,
        flush_failed: None,
        took_write: None,
        server_start: None,
        took_over: None,
        serve_failed: None,
        refused_for_room: None,
        at_rest: None,
        end_begun: None,
        io_errors: None,
        lost: None,
        counts: None,
    }
}

fn serving() -> Health {
    health(MgrPhase::Serving)
}

fn failed(reason: &str) -> Health {
    health(MgrPhase::Failed(reason.to_owned()))
}

fn line(text: &str) -> Vec<u8> {
    format!("{text}\n").into_bytes()
}

struct Served {
    _temp: TempDir,
    socket: PathBuf,
    task: JoinHandle<io::Result<()>>,
}

/// The serving side on a socket in a temp directory.
fn serve_with(says: Health, change: impl FnOnce(&mut ServeOptions)) -> Served {
    let temp = tempfile::tempdir().unwrap();
    let socket = temp.path().join("c.sock");
    let listener = bind_control(&socket).unwrap();
    let mut options = ServeOptions::new(own_uid());
    change(&mut options);
    let task = tokio::spawn(serve_control(listener, Arc::new(Says(says)), options));
    Served {
        _temp: temp,
        socket,
        task,
    }
}

fn serve(says: Health) -> Served {
    serve_with(says, |_| {})
}

/// Sends `request` as it is and reads what comes until the peer closes.
async fn raw(socket: &Path, request: &[u8]) -> Vec<u8> {
    let mut stream = UnixStream::connect(socket).await.unwrap();
    let mut answer = Vec::new();
    // A peer that closes at once fails the write or the read; then nothing
    // came.
    if stream.write_all(request).await.is_ok() {
        let _ = stream.read_to_end(&mut answer).await;
    }
    answer
}

/// A peer that reads one line and then sends `answer` as it is.
fn answers(answer: Vec<u8>) -> (TempDir, PathBuf) {
    let temp = tempfile::tempdir().unwrap();
    let socket = temp.path().join("c.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut reader = BufReader::new(&mut stream);
            reader.read_until(b'\n', &mut request).await.unwrap();
            let _ = stream.write_all(&answer).await;
        }
    });
    (temp, socket)
}

/// A socket whose peer never takes a connection: no answer comes.
fn mute() -> (TempDir, PathBuf, UnixListener) {
    let temp = tempfile::tempdir().unwrap();
    let socket = temp.path().join("mute.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    (temp, socket, listener)
}

/// The health that the peer at `socket` says.
async fn ask(socket: &Path) -> Health {
    SocketControl.health(socket, LONG).await.unwrap()
}

async fn health_from(answer: Vec<u8>) -> Result<Health, ControlError> {
    let (_temp, socket) = answers(answer);
    SocketControl.health(&socket, LONG).await
}

async fn stop_from(answer: Vec<u8>) -> Result<StopAnswer, ControlError> {
    let (_temp, socket) = answers(answer);
    SocketControl.stop(&socket, LONG).await
}

#[tokio::test]
async fn a_health_goes_round_in_every_phase_with_and_without_the_fields_that_may_be_absent() {
    let reason = MgrPhase::Failed("a made-up reason".to_owned());
    for phase in [
        MgrPhase::Starting,
        MgrPhase::Serving,
        MgrPhase::Stopping,
        reason,
    ] {
        let mut says = health(phase);
        let served = serve(says.clone());
        assert_eq!(ask(&served.socket).await, says);
        says.oldest_request_age_ms = Some(1500);
        says.block = Some(BlockNumber {
            major: 250,
            minor: 7,
        });
        says.mappings = Some(3);
        for flush_failed in [None, Some(false), Some(true)] {
            says.flush_failed = flush_failed;
            let served = serve(says.clone());
            assert_eq!(ask(&served.socket).await, says);
        }
        for took_write in [None, Some(false), Some(true)] {
            says.took_write = took_write;
            let served = serve(says.clone());
            assert_eq!(ask(&served.socket).await, says);
        }
    }
}

#[tokio::test]
async fn a_stop_is_answered_and_then_the_serving_ends() {
    let served = serve(serving());
    SocketControl.stop(&served.socket, LONG).await.unwrap();
    served.task.await.unwrap().unwrap();
    let after = SocketControl.health(&served.socket, LONG).await;
    assert!(matches!(after, Err(ControlError::Connect(_))), "{after:?}");
}

#[test]
fn the_lines_are_the_documented_bytes() {
    let request = |request| String::from_utf8(encode_request(request).unwrap()).unwrap();
    assert_eq!(
        request(Request::Health),
        "{\"version\":1,\"verb\":\"health\"}\n"
    );
    assert_eq!(
        request(Request::Stop),
        "{\"version\":1,\"verb\":\"stop\"}\n"
    );
    let answer = |answer: Answer| String::from_utf8(encode_answer(&answer).unwrap()).unwrap();
    assert_eq!(
        answer(Answer::Health(serving())),
        "{\"version\":1,\"answer\":\"health\",\"phase\":\"serving\",\"device_id\":7,\"owner_tag\":9}\n"
    );
    // "No flush failed" is said; a program that says nothing sends the
    // line above.
    let mut good = serving();
    good.flush_failed = Some(false);
    assert_eq!(
        answer(Answer::Health(good)),
        "{\"version\":1,\"answer\":\"health\",\"phase\":\"serving\",\"device_id\":7,\"owner_tag\":9,\
         \"flush_failed\":false}\n"
    );
    let mut all = failed("a made-up reason");
    all.oldest_request_age_ms = Some(1500);
    all.block = Some(BlockNumber {
        major: 250,
        minor: 7,
    });
    all.mappings = Some(3);
    all.flush_failed = Some(true);
    all.took_write = Some(false);
    assert_eq!(
        answer(Answer::Health(all)),
        "{\"version\":1,\"answer\":\"health\",\"phase\":\"failed\",\"reason\":\"a made-up reason\",\
         \"device_id\":7,\"owner_tag\":9,\"oldest_request_age_ms\":1500,\
         \"block\":{\"major\":250,\"minor\":7},\"mappings\":3,\"flush_failed\":true,\"took_write\":false}\n"
    );
    let text = answer(Answer::Health(health(MgrPhase::Starting)));
    assert_eq!(text.matches("starting").count(), 1);
    let text = answer(Answer::Health(health(MgrPhase::Stopping)));
    assert_eq!(text.matches("stopping").count(), 1);
    assert_eq!(
        answer(Answer::Stopped),
        "{\"version\":1,\"answer\":\"stopped\"}\n"
    );
    assert_eq!(
        request(Request::Rest),
        "{\"version\":1,\"verb\":\"rest\"}\n"
    );
    let write = Uuid::from_u128(1000);
    assert_eq!(
        answer(Answer::Resting { write }),
        "{\"version\":1,\"answer\":\"resting\",\"write\":\"00000000-0000-0000-0000-0000000003e8\"}\n"
    );
    assert_eq!(
        answer(Answer::HoldsWrites),
        "{\"version\":1,\"answer\":\"holds_writes\"}\n"
    );
    let names = [
        (Refusal::UnknownVerb, "unknown_verb"),
        (Refusal::Version, "version"),
        (Refusal::Malformed, "malformed"),
        (Refusal::TooLarge, "too_large"),
    ];
    for (refusal, name) in names {
        let text = format!("{{\"version\":1,\"answer\":\"refused\",\"refusal\":\"{name}\"}}\n");
        assert_eq!(answer(Answer::Refused(refusal)), text);
    }
}

#[tokio::test]
async fn a_field_that_a_side_does_not_know_is_passed_over() {
    let served = serve(serving());
    let request = line(r#"{"version":1,"later":[1,{"a":2}],"verb":"health","more":null}"#);
    let answer = raw(&served.socket, &request).await;
    assert_eq!(answer, encode_answer(&Answer::Health(serving())).unwrap());
    // The answer has two fields of a later program, and no count of
    // mappings as an earlier program sends it.
    let later = r#"{"version":1,"later":{"a":[1]},"answer":"health","phase":"serving","device_id":7,"owner_tag":9,"more":null}"#;
    assert_eq!(health_from(line(later)).await.unwrap(), serving());
    let later = r#"{"version":1,"answer":"stopped","phase":"later","more":1}"#;
    stop_from(line(later)).await.unwrap();
}

#[tokio::test]
async fn a_request_that_is_not_taken_gets_its_named_refusal_and_the_next_one_is_served() {
    let served = serve(serving());
    let mut over = vec![b' '; MAX_MESSAGE_BYTES];
    over.push(b'\n');
    let cases = [
        (
            line(r#"{"version":1,"verb":"later"}"#),
            Refusal::UnknownVerb,
        ),
        (line(r#"{"version":2,"verb":"health"}"#), Refusal::Version),
        (line(r#"{"version":2,"verb":"later"}"#), Refusal::Version),
        (line("not json"), Refusal::Malformed),
        (line(r#"{"version":1}"#), Refusal::Malformed),
        (over, Refusal::TooLarge),
    ];
    for (request, refusal) in cases {
        let answer = raw(&served.socket, &request).await;
        let refused = encode_answer(&Answer::Refused(refusal)).unwrap();
        assert_eq!(
            String::from_utf8(answer).unwrap(),
            String::from_utf8(refused).unwrap()
        );
        assert_eq!(ask(&served.socket).await, serving());
    }
    // A line of exactly the limit is read.
    let mut most = br#"{"version":1,"verb":"health"}"#.to_vec();
    most.resize(MAX_MESSAGE_BYTES - 1, b' ');
    most.push(b'\n');
    let answer = raw(&served.socket, &most).await;
    assert_eq!(answer, encode_answer(&Answer::Health(serving())).unwrap());
}

#[tokio::test]
async fn an_answer_that_is_not_one_of_the_protocol_is_a_named_error() {
    type Is = fn(&ControlError) -> bool;
    let malformed: Is = |error| matches!(error, ControlError::Malformed);
    let other: Is = |error| matches!(error, ControlError::OtherAnswer);
    let cases: [(&str, Is); 13] = [
        (r#"{"version":2,"answer":"later"}"#, |error| {
            matches!(error, ControlError::Version { found: 2 })
        }),
        ("not json", malformed),
        (r#"{"version":1}"#, malformed),
        (
            r#"{"version":1,"answer":"health","phase":"serving","owner_tag":9}"#,
            malformed,
        ),
        (
            r#"{"version":1,"answer":"health","phase":"serving","device_id":7}"#,
            malformed,
        ),
        (
            r#"{"version":1,"answer":"health","device_id":7,"owner_tag":9}"#,
            malformed,
        ),
        (
            r#"{"version":1,"answer":"health","phase":"failed","device_id":7,"owner_tag":9}"#,
            malformed,
        ),
        (r#"{"version":1,"answer":"refused"}"#, malformed),
        // What a later program may send: the caller does not know it.
        (r#"{"version":1,"answer":"later"}"#, other),
        (
            r#"{"version":1,"answer":"health","phase":"later","device_id":7,"owner_tag":9}"#,
            other,
        ),
        (
            r#"{"version":1,"answer":"refused","refusal":"later"}"#,
            other,
        ),
        // An answer to another request.
        (r#"{"version":1,"answer":"stopped"}"#, other),
        (
            r#"{"version":1,"answer":"refused","refusal":"version"}"#,
            |error| matches!(error, ControlError::Refused(Refusal::Version)),
        ),
    ];
    for (answer, is) in cases {
        let error = health_from(line(answer)).await.unwrap_err();
        assert!(is(&error), "{answer}: {error:?}");
    }
    let health = r#"{"version":1,"answer":"health","phase":"serving","device_id":7,"owner_tag":9}"#;
    let error = stop_from(line(health)).await.unwrap_err();
    assert!(other(&error), "{error:?}");
    let refusals = [
        ("unknown_verb", Refusal::UnknownVerb),
        ("malformed", Refusal::Malformed),
        ("too_large", Refusal::TooLarge),
    ];
    for (name, refusal) in refusals {
        let answer = format!(r#"{{"version":1,"answer":"refused","refusal":"{name}"}}"#);
        let error = stop_from(line(&answer)).await.unwrap_err();
        assert!(
            matches!(error, ControlError::Refused(got) if got == refusal),
            "{error:?}"
        );
    }
    // The peer closes with no answer, and in the middle of one.
    for cut in ["", r#"{"version":1,"answer":"stopped"}"#] {
        let error = stop_from(cut.as_bytes().to_vec()).await.unwrap_err();
        assert!(matches!(error, ControlError::Closed), "{cut}: {error:?}");
    }
}

#[tokio::test]
async fn an_answer_is_read_up_to_the_limit_and_a_reason_up_to_its_own() {
    let padded = |bytes: usize| {
        let mut answer = br#"{"version":1,"answer":"stopped"}"#.to_vec();
        answer.resize(bytes - 1, b' ');
        answer.push(b'\n');
        answer
    };
    stop_from(padded(MAX_MESSAGE_BYTES)).await.unwrap();
    let error = stop_from(padded(MAX_MESSAGE_BYTES + 1)).await.unwrap_err();
    assert!(matches!(error, ControlError::TooLarge), "{error:?}");

    let reason = |bytes: usize| {
        let reason = "r".repeat(bytes);
        line(&format!(
            r#"{{"version":1,"answer":"health","phase":"failed","reason":"{reason}","device_id":7,"owner_tag":9}}"#
        ))
    };
    let most = "r".repeat(MAX_REASON_BYTES);
    assert_eq!(
        health_from(reason(MAX_REASON_BYTES)).await.unwrap(),
        failed(&most)
    );
    let error = health_from(reason(MAX_REASON_BYTES + 1)).await.unwrap_err();
    assert!(matches!(error, ControlError::Malformed), "{error:?}");

    // The serving side cuts a longer reason, between two characters.
    let start = "r".repeat(MAX_REASON_BYTES - 2);
    for (long, cut) in [
        (format!("{start}rrr"), format!("{start}rr")),
        (format!("{start}r\u{e9}"), format!("{start}r")),
        (format!("{start}\u{e9}"), format!("{start}\u{e9}")),
    ] {
        let served = serve(failed(&long));
        assert_eq!(ask(&served.socket).await, failed(&cut));
    }
}

#[tokio::test]
async fn a_peer_of_another_user_gets_no_answer() {
    let served = serve_with(serving(), |options| options.allowed_uid += 1);
    let request = encode_request(Request::Health).unwrap();
    assert_eq!(raw(&served.socket, &request).await, b"");
    let error = SocketControl
        .health(&served.socket, LONG)
        .await
        .unwrap_err();
    assert!(
        matches!(error, ControlError::Closed | ControlError::Io(_)),
        "{error:?}"
    );
}

/// A server with a user of its own has to answer the one who manages it.
#[tokio::test]
async fn a_peer_of_the_second_user_is_answered() {
    let served = serve_with(serving(), |options| {
        options.also_allowed_uid = Some(options.allowed_uid);
        options.allowed_uid += 1;
    });
    let answered = SocketControl.health(&served.socket, LONG).await;
    assert!(answered.is_ok(), "{answered:?}");
}

/// A jailed server's folder is root's: its user is the folder's group. No
/// other folder of root's, and no other user's folder, names one by its group.
#[test]
fn a_sticky_folder_of_roots_names_its_server_by_its_group() {
    use super::socket::is_the_folders_server as is;
    assert!(is(2000, 0, 2000, 0o41770));
    assert!(!is(2001, 0, 2000, 0o41770));
    assert!(!is(2000, 0, 2000, 0o40770));
    assert!(!is(2000, 1000, 2000, 0o41770));
}

/// CI runs the tests as root, which owns `/tmp`. As root this runs the test
/// `name` again as another user, checks that it passed and answers true: the
/// caller then returns.
fn ran_as_another_user(name: &str) -> bool {
    use std::os::unix::process::CommandExt as _;

    if !rustix::process::geteuid().is_root() {
        return false;
    }
    // Reached through `/proc`, whatever the folders above the binary allow.
    let ran = std::process::Command::new("/proc/self/exe")
        .args([name, "--exact"])
        .uid(65534)
        .gid(65534)
        // That user may be kept out of the temporary directory of root.
        .env("TMPDIR", "/tmp")
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&ran.stdout);
    assert!(
        ran.status.success() && said.contains("test result: ok. 1 passed;"),
        "{name} as another user: {}\n{said}\n{}",
        ran.status,
        String::from_utf8_lossy(&ran.stderr)
    );
    true
}

/// The folder of the socket says whose it is. `/tmp` is root's on most
/// systems; where it is this user's, `/var/tmp` stands in.
#[tokio::test]
async fn a_socket_of_another_user_than_its_folder_is_not_spoken_to() {
    const NAME: &str = "control::tests::a_socket_of_another_user_than_its_folder_is_not_spoken_to";
    if ran_as_another_user(NAME) {
        return;
    }
    let folder = ["/tmp", "/var/tmp"]
        .into_iter()
        .find(|folder| std::fs::metadata(folder).is_ok_and(|found| found.uid() != own_uid()))
        .expect("a folder of another user");
    let socket = PathBuf::from(format!("{folder}/{}.sock", uuid::Uuid::now_v7()));
    let _listener = UnixListener::bind(&socket).unwrap();
    let error = SocketControl.health(&socket, LONG).await.unwrap_err();
    std::fs::remove_file(&socket).unwrap();
    assert!(matches!(error, ControlError::PeerUser { .. }), "{error:?}");
}

/// A bare name is in the current directory. The call is made in a process of
/// its own, so that no other test sees the directory change.
#[test]
fn a_socket_named_without_a_folder_is_spoken_to() {
    const NAME: &str = "control::tests::a_socket_named_without_a_folder_is_spoken_to";
    const IN_ITS_FOLDER: &str = "PPLX_SPACE_TEST_IN_SOCKET_FOLDER";
    if std::env::var_os(IN_ITS_FOLDER).is_none() {
        let folder = TempDir::new().unwrap();
        let ran = std::process::Command::new(std::env::current_exe().unwrap())
            .args([NAME, "--exact", "--nocapture"])
            .env(IN_ITS_FOLDER, "1")
            .current_dir(folder.path())
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&ran.stdout);
        let why = String::from_utf8_lossy(&ran.stderr);
        assert!(ran.status.success(), "{said}{why}");
        assert!(said.contains("1 passed"), "{said}");
        return;
    }
    let mut runtime = tokio::runtime::Builder::new_current_thread();
    runtime.enable_all().build().unwrap().block_on(async {
        let socket = std::path::Path::new("c.sock");
        let _listener = bind_control(socket).unwrap();
        socket::connect(socket, None, false).await.unwrap();
    });
}

/// The check of the process is put to every verb, and one that says no ends
/// the call before a request is sent.
#[tokio::test]
async fn an_answer_of_a_process_that_is_not_the_server_is_not_taken() {
    let served = serve(serving());
    let server = std::process::id().cast_signed();
    let knows = ServerControl::new(Arc::new(move |_: &Path, pid| pid == server));
    knows.health(&served.socket, LONG).await.unwrap();
    let other = ServerControl::new(Arc::new(|_: &Path, _| false));
    let error = other.health(&served.socket, LONG).await.unwrap_err();
    assert!(
        matches!(error, ControlError::OtherProcess { pid: Some(pid) } if pid == server),
        "{error:?}"
    );
}

/// A jailed server's: on a kernel that cannot refuse passed files, nothing is
/// sent to it.
#[tokio::test]
async fn a_server_is_not_spoken_to_where_its_files_cannot_be_refused() {
    let served = serve(serving());
    let strict = ServerControl::new(Arc::new(|_: &Path, _| true)).refusing_passed_files();
    let answered = strict.health(&served.socket, LONG).await;
    match SocketControl::can_refuse_passed_files() {
        Ok(()) => drop(answered.unwrap()),
        Err(_) => assert!(
            matches!(answered, Err(ControlError::PassRights(_))),
            "{answered:?}"
        ),
    }
}

/// Skipped where the kernel cannot refuse, before Linux 6.16.
#[tokio::test]
async fn a_file_passed_with_an_answer_is_refused() {
    if SocketControl::can_refuse_passed_files().is_err() {
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let socket = temp.path().join("passes.sock");
    let listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    let sends = std::thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let line = [IoSlice::new(b"{}\n")];
        let files = [stream.as_raw_fd()];
        sendmsg::<()>(
            stream.as_raw_fd(),
            &line,
            &[ControlMessage::ScmRights(&files)],
            MsgFlags::empty(),
            None,
        )
    });
    let _answer = SocketControl.health(&socket, LONG).await;
    assert_eq!(sends.join().unwrap(), Err(Errno::EPERM));
}

#[tokio::test]
async fn a_call_names_a_socket_that_is_not_there_and_ends_at_its_limit() {
    let temp = tempfile::tempdir().unwrap();
    let error = SocketControl
        .health(&temp.path().join("none.sock"), LONG)
        .await
        .unwrap_err();
    assert!(matches!(error, ControlError::Connect(_)), "{error:?}");
    let (_temp, socket, _listener) = mute();
    let limit = Duration::from_millis(100);
    let begin = Instant::now();
    let error = SocketControl.stop(&socket, limit).await.unwrap_err();
    assert!(matches!(error, ControlError::TimedOut), "{error:?}");
    assert!(begin.elapsed() >= limit);
}

#[tokio::test]
async fn a_peer_that_sends_no_whole_line_is_dropped_at_the_limit_and_holds_its_place_until_then() {
    let limit = Duration::from_millis(300);
    let served = serve_with(serving(), |options| {
        options.request_limit = limit;
        options.max_peers = 1;
    });
    let begin = Instant::now();
    let mut silent = UnixStream::connect(&served.socket).await.unwrap();
    silent.write_all(br#"{"version":1,"#).await.unwrap();
    // The one place is taken, so the next peer waits for the drop.
    assert_eq!(ask(&served.socket).await, serving());
    assert!(begin.elapsed() >= limit);
    let mut answer = Vec::new();
    silent.read_to_end(&mut answer).await.unwrap();
    assert_eq!(answer, b"");
    // No place at all is one place.
    let served = serve_with(serving(), |options| options.max_peers = 0);
    let short = Duration::from_secs(5);
    assert_eq!(
        SocketControl.health(&served.socket, short).await.unwrap(),
        serving()
    );
}

#[tokio::test]
async fn a_health_call_takes_the_longest_limit_and_a_limit_of_zero() {
    let served = serve(serving());
    assert_eq!(
        SocketControl
            .health(&served.socket, Duration::MAX)
            .await
            .unwrap(),
        serving()
    );
    let (_temp, socket, _listener) = mute();
    let none = SocketControl.health(&socket, Duration::ZERO).await;
    assert!(matches!(none, Err(ControlError::TimedOut)), "{none:?}");
}

#[tokio::test]
async fn a_stop_call_takes_the_longest_limit_and_a_limit_of_zero() {
    let (_temp, socket, _listener) = mute();
    let none = SocketControl.stop(&socket, Duration::ZERO).await;
    assert!(matches!(none, Err(ControlError::TimedOut)), "{none:?}");
    let served = serve(serving());
    SocketControl
        .stop(&served.socket, Duration::MAX)
        .await
        .unwrap();
    served.task.await.unwrap().unwrap();
}

#[tokio::test]
async fn the_serving_takes_the_longest_request_limit_and_a_limit_of_zero() {
    let served = serve_with(serving(), |options| options.request_limit = Duration::MAX);
    assert_eq!(ask(&served.socket).await, serving());
    // With no time for its request, a peer that has sent nothing is dropped.
    let served = serve_with(serving(), |options| options.request_limit = Duration::ZERO);
    let dropped = tokio::time::timeout(LONG, raw(&served.socket, b""));
    assert_eq!(dropped.await.unwrap(), b"");
}

#[tokio::test]
async fn bind_control_takes_the_place_of_a_socket_and_of_nothing_else() {
    let temp = tempfile::tempdir().unwrap();
    let mode = |path: &Path| {
        std::fs::symlink_metadata(path)
            .unwrap()
            .permissions()
            .mode()
            & 0o7777
    };
    let absent = bind_control(&temp.path().join("none/c.sock")).unwrap_err();
    assert_eq!(absent.kind(), ErrorKind::NotFound);

    let socket = temp.path().join("c.sock");
    drop(bind_control(&socket).unwrap());
    assert_eq!(mode(&socket), SOCKET_MODE);
    // The socket that the dropped listener left is stale: nothing answers.
    let stale = SocketControl.health(&socket, LONG).await;
    assert!(matches!(stale, Err(ControlError::Connect(_))), "{stale:?}");
    std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o666)).unwrap();
    let listener = bind_control(&socket).unwrap();
    assert_eq!(mode(&socket), 0o600);
    tokio::spawn(serve_control(
        listener,
        Arc::new(Says(serving())),
        ServeOptions::new(own_uid()),
    ));
    assert_eq!(ask(&socket).await, serving());

    let (file, directory) = (temp.path().join("file"), temp.path().join("directory"));
    let link = temp.path().join("link");
    std::fs::write(&file, b"kept").unwrap();
    std::fs::create_dir(&directory).unwrap();
    symlink(&socket, &link).unwrap();
    for path in [&file, &directory, &link] {
        let refused = bind_control(path).unwrap_err();
        assert_eq!(refused.kind(), ErrorKind::AlreadyExists, "{path:?}");
    }
    assert_eq!(std::fs::read(&file).unwrap(), b"kept");
    assert!(std::fs::symlink_metadata(&directory).unwrap().is_dir());
    assert_eq!(std::fs::read_link(&link).unwrap(), socket);
    // The link's target is the live socket, and it still answers.
    assert_eq!(ask(&socket).await, serving());
}

/// A fill from before the request.
struct Before;

#[async_trait]
impl Control for Before {
    async fn health(&self, _: &Path, _: Duration) -> Result<Health, ControlError> {
        Err(ControlError::Closed)
    }

    async fn stop(&self, _: &Path, _: Duration) -> Result<StopAnswer, ControlError> {
        Err(ControlError::Closed)
    }
}

#[tokio::test]
async fn a_program_that_does_not_know_the_request_refuses_it_by_name() {
    let unknown = r#"{"version":1,"answer":"refused","refusal":"unknown_verb"}"#;
    let (_temp, socket) = answers(line(unknown));
    let controls: [&dyn Control; 2] = [&SocketControl, &Before];
    for control in controls {
        let write = Uuid::from_u128(1);
        let seal = Uuid::from_u128(9);
        let held = control
            .seal_hold(
                &socket,
                SealHold {
                    seal,
                    write,
                    last: false,
                    merged: None,
                },
                LONG,
            )
            .await;
        assert!(
            matches!(held, Err(ControlError::Refused(Refusal::UnknownVerb))),
            "{held:?}"
        );
        let refused = control.rest(&socket, LONG).await;
        assert!(
            matches!(refused, Err(ControlError::Refused(Refusal::UnknownVerb))),
            "{refused:?}"
        );
    }
}

#[tokio::test]
async fn a_resting_answer_without_a_write_file_is_malformed() {
    for answer in [
        r#"{"version":1,"answer":"resting"}"#,
        r#"{"version":1,"answer":"resting","write":null}"#,
        r#"{"version":1,"answer":"resting","write":""}"#,
        r#"{"version":1,"answer":"resting","write":"write.data"}"#,
        r#"{"version":1,"answer":"resting","write":7}"#,
    ] {
        let (_temp, socket) = answers(line(answer));
        let got = SocketControl.rest(&socket, LONG).await;
        assert!(
            matches!(got, Err(ControlError::Malformed)),
            "{answer}: {got:?}"
        );
    }
}

#[tokio::test]
async fn an_answer_to_rest_that_is_none_of_its_two_is_never_resting() {
    let write = "00000000-0000-0000-0000-0000000003e8";
    for kind in ["later", "stopped", "rested"] {
        let answer = format!(r#"{{"version":1,"answer":"{kind}","write":"{write}"}}"#);
        let (_temp, socket) = answers(line(&answer));
        let got = SocketControl.rest(&socket, LONG).await;
        assert!(
            matches!(got, Err(ControlError::OtherAnswer)),
            "{kind}: {got:?}"
        );
    }
}

/// The write file to come, as the requests of a seal name it.
fn coming(number: u128) -> WriteFile {
    WriteFile {
        id: Uuid::from_u128(number),
        parent: None,
        data: format!("data-{number}"),
        index: format!("index-{number}"),
    }
}

/// An older peer must keep reading the line of a timed seal, and the limits
/// stay when the word is absent.
#[test]
fn only_the_line_of_a_last_seal_says_last() {
    let ask = Request::SealHold(SealHold {
        seal: Uuid::from_u128(3),
        write: Uuid::from_u128(1),
        last: true,
        merged: None,
    });
    let line = String::from_utf8(encode_request(ask.clone()).unwrap()).unwrap();
    assert!(line.trim_end().ends_with(r#""last":true}"#), "{line}");
    assert_eq!(decode_request(line.trim_end().as_bytes()).unwrap(), ask);
}

#[test]
fn the_lines_of_a_seal_are_these_bytes_and_are_read_back() {
    let (write, next) = (Uuid::from_u128(1), Uuid::from_u128(2));
    let seal = Uuid::from_u128(3);
    let id = |number: u8| format!(r#""00000000-0000-0000-0000-00000000000{number}""#);
    let (one, two, three) = (id(1), id(2), id(3));
    let requests = [
        (
            Request::SealHold(SealHold {
                seal,
                write,
                last: false,
                merged: None,
            }),
            format!(r#"{{"version":1,"verb":"seal_hold","seal":{three},"write":{one}}}"#),
        ),
        (
            Request::SealSwitch(SealSwitch {
                seal,
                write,
                coming: coming(2),
                merged: None,
            }),
            format!(
                r#"{{"version":1,"verb":"seal_switch","seal":{three},"write":{one},"coming":{{"id":{two},"data":"data-2","index":"index-2"}}}}"#
            ),
        ),
        (
            Request::SealGoOn(SealGoOn { seal, write }),
            format!(r#"{{"version":1,"verb":"seal_go_on","seal":{three},"write":{one}}}"#),
        ),
    ];
    for (request, text) in requests {
        assert_eq!(encode_request(request.clone()).unwrap(), line(&text));
        assert_eq!(decode_request(&line(&text)), Ok(request));
    }
    let held = |took_write| {
        Answer::SealHeld(SealHeld {
            seal,
            write,
            length: 3,
            index_length: 4,
            virtual_size: 5,
            took_write,
            merged: None,
        })
    };
    let lengths = r#""length":3,"index_length":4,"virtual_size":5"#;
    let opened = Answer::SealHeld(SealHeld {
        seal,
        write,
        length: 3,
        index_length: 4,
        virtual_size: 5,
        took_write: None,
        merged: Some(next),
    });
    let mut answers = vec![
        (
            opened,
            format!(
                r#"{{"version":1,"answer":"seal_held","seal":{three},"write":{one},{lengths},"merged":{two}}}"#
            ),
        ),
        (
            held(Some(false)),
            format!(
                r#"{{"version":1,"answer":"seal_held","seal":{three},"write":{one},{lengths},"took_write":false}}"#
            ),
        ),
        (
            held(None),
            format!(
                r#"{{"version":1,"answer":"seal_held","seal":{three},"write":{one},{lengths}}}"#
            ),
        ),
        (
            Answer::SealSwitched(SealSwitched {
                seal,
                write,
                coming: next,
                length: 3,
                meta_sha256: "made-up".to_owned(),
                merged: None,
            }),
            format!(
                r#"{{"version":1,"answer":"seal_switched","seal":{three},"write":{one},"length":3,"meta_sha256":"made-up","coming":{two}}}"#
            ),
        ),
        (
            Answer::SealGoingOn(SealGoingOn {
                seal,
                write,
                current: next,
            }),
            format!(
                r#"{{"version":1,"answer":"seal_going_on","seal":{three},"write":{one},"current":{two}}}"#
            ),
        ),
    ];
    for (refusal, name) in [
        (SealRefusal::NotHeld, "not_held"),
        (SealRefusal::OtherFile, "other_file"),
        (SealRefusal::Undone, "undone"),
        (SealRefusal::Failed, "failed"),
        (SealRefusal::OverTop, "over_top"),
        (SealRefusal::NoRoom, "no_room"),
        (SealRefusal::RoomNotCounted, "room_not_counted"),
    ] {
        let text = format!(r#"{{"version":1,"answer":"seal_refused","refusal":"{name}"}}"#);
        answers.push((Answer::SealRefused(refusal), text));
    }
    for (answer, text) in answers {
        assert_eq!(encode_answer(&answer).unwrap(), line(&text));
        assert_eq!(decode_answer(&line(&text)).unwrap(), answer);
    }
    // What a supervisor makes of a refusal that is newer than it is: an
    // error, on which it lets the seal go, and never a seal that is done.
    let newer = r#"{"version":1,"answer":"seal_refused","refusal":"newer"}"#;
    assert!(matches!(
        decode_answer(&line(newer)),
        Err(ControlError::OtherAnswer)
    ));
}

#[test]
fn a_seal_line_without_a_field_that_it_needs_is_malformed() {
    let write = "00000000-0000-0000-0000-000000000001";
    for request in [
        r#"{"version":1,"verb":"seal_hold"}"#.to_owned(),
        format!(r#"{{"version":1,"verb":"seal_hold","write":"{write}"}}"#),
        format!(r#"{{"version":1,"verb":"seal_go_on","seal":"{write}","write":7}}"#),
        format!(r#"{{"version":1,"verb":"seal_switch","seal":"{write}","write":"{write}"}}"#),
    ] {
        let read = decode_request(&line(&request));
        assert_eq!(read, Err(Refusal::Malformed), "{request}");
    }
    // A verb that this side does not know is that, whatever it holds.
    let later = line(r#"{"version":1,"verb":"seal_later","write":7}"#);
    assert_eq!(decode_request(&later), Err(Refusal::UnknownVerb));
    let held = format!(
        r#"{{"version":1,"answer":"seal_held","seal":"{write}","write":"{write}","length":1,"virtual_size":1}}"#
    );
    let got = decode_answer(&line(&held));
    assert!(matches!(got, Err(ControlError::Malformed)), "{got:?}");
}

#[tokio::test]
async fn what_a_witness_is_told_goes_over_the_socket() {
    let served = serve(serving());
    let heard = SocketControl.witness(&served.socket, LONG).await.unwrap();
    assert_eq!(heard, SEEN);
}

#[test]
fn a_witness_call_outlasts_the_programs_answer_and_that_the_check() {
    assert!(WITNESS_CHECK_LIMIT < WITNESS_ANSWER_LIMIT);
    assert!(WITNESS_ANSWER_LIMIT < WITNESS_CALL_LIMIT);
}

fn switch_ask() -> SealSwitch {
    SealSwitch {
        seal: Uuid::from_u128(9),
        write: Uuid::from_u128(1),
        coming: WriteFile {
            id: Uuid::from_u128(9),
            parent: Some(Uuid::from_u128(1)),
            data: "data-9".to_owned(),
            index: "index-9".to_owned(),
        },
        merged: None,
    }
}

#[tokio::test]
async fn a_seal_refusal_that_is_not_known_is_never_read_as_a_known_one() {
    let later = r#"{"version":1,"answer":"seal_refused","refusal":"later"}"#;
    let (_temp, socket) = answers(line(later));
    let got = SocketControl.seal_switch(&socket, switch_ask(), LONG).await;
    assert!(matches!(got, Err(ControlError::OtherAnswer)), "{got:?}");
    let none = r#"{"version":1,"answer":"seal_refused"}"#;
    let (_temp, socket) = answers(line(none));
    let got = SocketControl.seal_switch(&socket, switch_ask(), LONG).await;
    assert!(matches!(got, Err(ControlError::Malformed)), "{got:?}");
}

#[tokio::test]
async fn a_fill_from_before_the_switch_and_the_go_on_refuses_both_by_name() {
    let socket = PathBuf::from("/made-up.sock");
    let got = Before.seal_switch(&socket, switch_ask(), LONG).await;
    assert!(
        matches!(got, Err(ControlError::Refused(Refusal::UnknownVerb))),
        "{got:?}"
    );
    let ask = SealGoOn {
        seal: Uuid::from_u128(9),
        write: Uuid::from_u128(1),
    };
    let got = Before.seal_go_on(&socket, ask, LONG).await;
    assert!(
        matches!(got, Err(ControlError::Refused(Refusal::UnknownVerb))),
        "{got:?}"
    );
}

/// A field that one side drops reads as not known, and saves would end for it.
#[tokio::test]
async fn health_carries_what_a_restart_needs_over_the_socket() {
    let says = Health {
        server_start: Some(uuid::Uuid::from_u128(5)),
        took_over: Some(false),
        serve_failed: Some(true),
        refused_for_room: Some(false),
        at_rest: Some(true),
        ..serving()
    };
    let served = serve(says.clone());
    assert_eq!(ask(&served.socket).await, says);
}

#[tokio::test]
async fn the_reads_that_wait_are_read_from_their_answer() {
    let answer = r#"{"version":1,"answer":"store_reads_waiting","count":2,"oldest_age_ms":70}"#;
    let (_temp, socket) = answers(line(answer));
    let waiting = SocketControl.store_reads_waiting(&socket, LONG).await;
    let said = StoreReadsWaiting {
        count: 2,
        oldest_age_ms: 70,
        ..StoreReadsWaiting::default()
    };
    assert_eq!(waiting.unwrap(), said);
}

#[tokio::test]
async fn the_writes_that_wait_are_read_beside_the_reads() {
    let answer = r#"{"version":1,"answer":"store_reads_waiting","count":0,"oldest_age_ms":0,"writes":4,"writes_oldest_age_ms":900}"#;
    let (_temp, socket) = answers(line(answer));
    let waiting = SocketControl.store_reads_waiting(&socket, LONG).await;
    let said = StoreReadsWaiting {
        writes: 4,
        writes_oldest_age_ms: 900,
        ..StoreReadsWaiting::default()
    };
    assert_eq!(waiting.unwrap(), said);
}

#[tokio::test]
async fn the_reads_that_were_failed_are_read_from_their_answer() {
    let answer = r#"{"version":1,"answer":"reads_failed","count":3}"#;
    let (_temp, socket) = answers(line(answer));
    let failed = SocketControl.fail_waiting_reads(&socket, LONG).await;
    assert_eq!(failed.unwrap(), 3);
}

/// The counts of a program's troubles go over the real line, and a line of a
/// program from before them says none, which is not zero.
#[tokio::test]
async fn health_carries_the_counts_and_an_older_program_says_none() {
    let counts = crate::control::Counts {
        process: uuid::Uuid::from_u128(6),
        word_unread: 1,
        word_not_removed: 2,
        threads_refused: 3,
        write_floor: 4,
        open_files: None,
    };
    let says = Health {
        counts: Some(counts),
        ..serving()
    };
    let served = serve(says.clone());
    assert_eq!(ask(&served.socket).await, says);

    let older = r#"{"version":1,"answer":"health","phase":"serving","device_id":7,"owner_tag":9}"#;
    let (_temp, socket) = answers(line(older));
    assert_eq!(ask(&socket).await.counts, None);

    // A later program may say more, at both levels.
    let later = r#"{"version":1,"answer":"health","phase":"serving","device_id":7,"owner_tag":9,"later":1,"counts":{"process":"00000000-0000-0000-0000-000000000006","word_unread":1,"word_not_removed":2,"threads_refused":3,"write_floor":4,"later":5}}"#;
    let (_temp, socket) = answers(line(later));
    assert_eq!(ask(&socket).await.counts, Some(counts));
}

#[test]
fn the_lines_of_a_limit_on_writes() {
    for (limit_bytes, text) in [
        (None, "{\"version\":1,\"verb\":\"hold_writes\"}\n"),
        (
            Some(5),
            "{\"version\":1,\"verb\":\"hold_writes\",\"limit_bytes\":5}\n",
        ),
    ] {
        let request = Request::HoldWrites { limit_bytes };
        assert_eq!(encode_request(request.clone()).unwrap(), text.as_bytes());
        assert_eq!(decode_request(text.as_bytes()), Ok(request));
    }
    let held = Answer::WritesHeld(super::WritesHeld {
        taken_bytes: 3,
        waiting: 2,
    });
    let line = encode_answer(&held).unwrap();
    assert_eq!(decode_answer(&line).unwrap(), held);
}

/// A change by the path after the bind can follow a link that someone else
/// put there. The folder is watched for any change to the entry's metadata.
#[tokio::test]
async fn bind_control_changes_nothing_by_the_path_of_the_socket() {
    use rustix::fs::inotify;

    let temp = tempfile::tempdir().unwrap();
    let watch = inotify::init(inotify::CreateFlags::NONBLOCK).unwrap();
    let flags = inotify::WatchFlags::CREATE | inotify::WatchFlags::ATTRIB;
    inotify::add_watch(&watch, temp.path(), flags).unwrap();
    let _listener = bind_control(&temp.path().join("c.sock")).unwrap();
    let mut buffer = [std::mem::MaybeUninit::uninit(); 512];
    let mut events = inotify::Reader::new(&watch, &mut buffer);
    let mut seen = inotify::ReadFlags::empty();
    while let Ok(event) = events.next() {
        seen |= event.events();
    }
    assert_eq!(seen, inotify::ReadFlags::CREATE);
}

#[tokio::test]
async fn bind_control_refuses_a_folder_that_another_user_can_change() {
    let temp = tempfile::tempdir().unwrap();
    let socket = temp.path().join("c.sock");
    let folder_mode = |mode| {
        std::fs::set_permissions(temp.path(), std::fs::Permissions::from_mode(mode)).unwrap();
    };
    for mode in [0o777, 0o770, 0o707] {
        folder_mode(mode);
        let refused = bind_control(&socket)
            .map(drop)
            .map_err(|error| error.kind());
        assert_eq!(refused, Err(ErrorKind::PermissionDenied), "{mode:o}");
        assert!(!socket.exists(), "{mode:o}");
    }
    // In a sticky folder only the owner of an entry can take it out.
    folder_mode(0o1777);
    bind_control(&socket).unwrap();
}

/// The mode comes with the bind, so a umask can narrow it: that is said, not
/// passed over. A process of its own, as the umask is of the whole process.
#[test]
fn bind_control_says_that_a_umask_took_a_bit_of_the_mode() {
    const NAME: &str = "control::tests::bind_control_says_that_a_umask_took_a_bit_of_the_mode";
    const ALONE: &str = "PPLX_SPACE_TEST_UMASK";
    if std::env::var_os(ALONE).is_none() {
        let ran = std::process::Command::new(std::env::current_exe().unwrap())
            .args([NAME, "--exact"])
            .env(ALONE, "1")
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&ran.stdout);
        assert!(ran.status.success() && said.contains("1 passed"), "{said}");
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    rustix::process::umask(rustix::fs::Mode::WUSR);
    let mut runtime = tokio::runtime::Builder::new_current_thread();
    let runtime = runtime.enable_all().build().unwrap();
    let bound = runtime.block_on(async { bind_control(&temp.path().join("c.sock")).map(drop) });
    let bound = bound.map_err(|error| error.kind());
    assert_eq!(bound, Err(ErrorKind::PermissionDenied));
}

/// A limit short enough to stall past, and a stall that is past it.
const SHORT: Duration = Duration::from_millis(50);
const STALL: Duration = Duration::from_millis(100);

/// The reply and the end of the limit are both there when the caller runs
/// again: the reply is late.
#[tokio::test]
async fn a_reply_that_is_read_after_the_limit_is_not_taken() {
    let temp = tempfile::tempdir().unwrap();
    let socket = temp.path().join("c.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let peer = async {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        let mut reader = BufReader::new(&mut stream);
        reader.read_until(b'\n', &mut request).await.unwrap();
        // The whole runtime stands, and the reply is written meanwhile.
        std::thread::sleep(STALL);
        let mut stream = stream.into_std().unwrap();
        std::io::Write::write_all(&mut stream, &encode_answer(&Answer::Stopped).unwrap()).unwrap();
        stream
    };
    let (got, _peer) = tokio::join!(SocketControl.stop(&socket, SHORT), peer);
    assert!(matches!(got, Err(ControlError::TimedOut)), "{got:?}");
}

#[tokio::test]
async fn a_request_that_is_read_after_the_limit_is_not_handled() {
    let served = serve_with(serving(), |options| options.request_limit = SHORT);
    let mut peer = std::os::unix::net::UnixStream::connect(&served.socket).unwrap();
    // The peer is taken and waits for its line.
    tokio::time::sleep(SHORT / 5).await;
    std::thread::sleep(STALL);
    let stop = encode_request(Request::Stop).unwrap();
    std::io::Write::write_all(&mut peer, &stop).unwrap();
    peer.set_nonblocking(true).unwrap();
    let mut peer = UnixStream::from_std(peer).unwrap();
    let mut answer = Vec::new();
    let _ = peer.read_to_end(&mut answer).await;
    assert_eq!(String::from_utf8(answer).unwrap(), "");
    // The stop was not done: the program still serves.
    assert_eq!(ask(&served.socket).await, serving());
}

/// The check of the server can use up the limit with no wait in between: the
/// request, which can change the program, must then stay here.
#[tokio::test]
async fn nothing_is_sent_once_the_limit_has_passed() {
    let temp = tempfile::tempdir().unwrap();
    let socket = temp.path().join("c.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let slow = ServerControl::new(Arc::new(|_: &Path, _| {
        std::thread::sleep(STALL);
        true
    }));
    let got = slow.stop(&socket, SHORT).await;
    assert!(matches!(got, Err(ControlError::TimedOut)), "{got:?}");
    let (mut stream, _) = listener.accept().await.unwrap();
    let mut sent = Vec::new();
    stream.read_to_end(&mut sent).await.unwrap();
    assert_eq!(String::from_utf8(sent).unwrap(), "");
}

/// What the caller makes of `answer` to `request`, as the peer sends it.
async fn seal_answered(request: &Request, answer: &Answer) -> Result<(), ControlError> {
    let (_temp, socket) = answers(encode_answer(answer).unwrap());
    let control = SocketControl;
    match request.clone() {
        Request::SealHold(ask) => control.seal_hold(&socket, ask, LONG).await.map(drop),
        Request::SealSwitch(ask) => control.seal_switch(&socket, ask, LONG).await.map(drop),
        Request::SealGoOn(ask) => control.seal_go_on(&socket, ask, LONG).await.map(drop),
        other => panic!("not a request of a seal: {other:?}"),
    }
}

#[tokio::test]
async fn an_answer_to_a_seal_is_taken_only_for_what_was_asked() {
    let (seal, write, next, other) = (
        Uuid::from_u128(3),
        Uuid::from_u128(1),
        Uuid::from_u128(2),
        Uuid::from_u128(4),
    );
    let merged = SealMerged {
        id: Uuid::from_u128(5),
        file: "merged".to_owned(),
    };
    let hold = Request::SealHold(SealHold {
        seal,
        write,
        last: false,
        merged: Some(SealMergedRun {
            id: merged.id,
            file: merged.file.clone(),
            run: Vec::new(),
            size: 0,
            below: Vec::new(),
            meta_sha256: String::new(),
            below_meta_sha256: Vec::new(),
            stands_for: Vec::new(),
        }),
    });
    let switch = Request::SealSwitch(SealSwitch {
        seal,
        write,
        coming: coming(2),
        merged: Some(merged.clone()),
    });
    let go_on = Request::SealGoOn(SealGoOn { seal, write });
    let held = SealHeld {
        seal,
        write,
        length: 3,
        index_length: 4,
        virtual_size: 5,
        took_write: None,
        merged: Some(merged.id),
    };
    let switched = SealSwitched {
        seal,
        write,
        coming: next,
        length: 3,
        meta_sha256: "made-up".to_owned(),
        merged: Some(merged.clone()),
    };
    let going = SealGoingOn {
        seal,
        write,
        current: next,
    };
    let other_merged = SealMerged {
        id: other,
        ..merged.clone()
    };
    let refused = Answer::SealRefused;
    let mut cases = vec![
        (&hold, Answer::SealHeld(held), true),
        (
            &hold,
            Answer::SealHeld(SealHeld {
                merged: None,
                ..held
            }),
            true,
        ),
        (
            &hold,
            Answer::SealHeld(SealHeld {
                seal: other,
                ..held
            }),
            false,
        ),
        (
            &hold,
            Answer::SealHeld(SealHeld {
                write: other,
                ..held
            }),
            false,
        ),
        (
            &hold,
            Answer::SealHeld(SealHeld {
                merged: Some(other),
                ..held
            }),
            false,
        ),
        (&switch, Answer::SealSwitched(switched.clone()), true),
        (
            &switch,
            Answer::SealSwitched(SealSwitched {
                merged: None,
                ..switched.clone()
            }),
            true,
        ),
        (
            &switch,
            Answer::SealSwitched(SealSwitched {
                seal: other,
                ..switched.clone()
            }),
            false,
        ),
        (
            &switch,
            Answer::SealSwitched(SealSwitched {
                write: other,
                ..switched.clone()
            }),
            false,
        ),
        (
            &switch,
            Answer::SealSwitched(SealSwitched {
                coming: other,
                ..switched.clone()
            }),
            false,
        ),
        (
            &switch,
            Answer::SealSwitched(SealSwitched {
                merged: Some(other_merged),
                ..switched
            }),
            false,
        ),
        // The current write file of a go-on can be any.
        (&go_on, Answer::SealGoingOn(going), true),
        (
            &go_on,
            Answer::SealGoingOn(SealGoingOn {
                current: other,
                ..going
            }),
            true,
        ),
        (
            &go_on,
            Answer::SealGoingOn(SealGoingOn {
                seal: other,
                ..going
            }),
            false,
        ),
        (
            &go_on,
            Answer::SealGoingOn(SealGoingOn {
                write: other,
                ..going
            }),
            false,
        ),
    ];
    for refusal in [
        SealRefusal::OverTop,
        SealRefusal::NoRoom,
        SealRefusal::RoomNotCounted,
    ] {
        cases.push((&hold, refused(refusal), true));
        cases.push((&switch, refused(refusal), false));
        cases.push((&go_on, refused(refusal), false));
    }
    for refusal in [
        SealRefusal::NotHeld,
        SealRefusal::OtherFile,
        SealRefusal::Undone,
        SealRefusal::Failed,
    ] {
        for request in [&hold, &switch, &go_on] {
            cases.push((request, refused(refusal), true));
        }
    }
    for (request, answer, taken) in cases {
        let got = seal_answered(request, &answer).await;
        match got {
            Ok(()) => assert!(taken, "{request:?}: {answer:?}"),
            Err(ControlError::OtherAnswer) => assert!(!taken, "{request:?}: {answer:?}"),
            Err(error) => panic!("{answer:?}: {error}"),
        }
    }
}

/// The names of files in a request go to the file system: each one must be a
/// plain name that a record can give such a file.
#[test]
fn a_request_with_a_file_name_that_leaves_the_folder_is_malformed() {
    let id = "00000000-0000-0000-0000-000000000001";
    let switch = |data: &str, index: &str, merged: &str| {
        line(&format!(
            r#"{{"version":1,"verb":"seal_switch","seal":"{id}","write":"{id}","coming":{{"id":"{id}","data":"{data}","index":"{index}"}},"merged":{{"id":"{id}","file":"{merged}"}}}}"#
        ))
    };
    let hold = |file: &str| {
        line(&format!(
            r#"{{"version":1,"verb":"seal_hold","seal":"{id}","write":"{id}","merged":{{"id":"{id}","file":"{file}","run":[]}}}}"#
        ))
    };
    decode_request(&switch("data", "index", "merged")).unwrap();
    decode_request(&hold("merged")).unwrap();
    for name in ["../outside", "/etc/passwd", "a/b", "..", "", "server.json"] {
        for request in [
            switch(name, "index", "merged"),
            switch("data", name, "merged"),
            switch("data", "index", name),
            hold(name),
        ] {
            let read = decode_request(&request);
            assert_eq!(read, Err(Refusal::Malformed), "{name}");
        }
    }
    // One file cannot be both.
    let same = decode_request(&switch("data", "DATA", "merged"));
    assert_eq!(same, Err(Refusal::Malformed));
}

/// A line over the limit would only be refused by the other side.
#[tokio::test]
async fn a_line_over_the_limit_is_not_sent() {
    let ask = |length: usize| SealHold {
        seal: Uuid::from_u128(3),
        write: Uuid::from_u128(1),
        last: false,
        merged: Some(SealMergedRun {
            id: Uuid::from_u128(5),
            file: "f".repeat(length),
            run: Vec::new(),
            size: 0,
            below: Vec::new(),
            meta_sha256: String::new(),
            below_meta_sha256: Vec::new(),
            stands_for: Vec::new(),
        }),
    };
    let (_temp, socket, listener) = mute();
    let got = SocketControl
        .seal_hold(&socket, ask(MAX_MESSAGE_BYTES), SHORT)
        .await;
    assert!(matches!(got, Err(ControlError::TooLarge)), "{got:?}");
    // The newline is a byte of the limit.
    let bytes = encode_request(Request::SealHold(ask(1))).unwrap().len();
    let most = MAX_MESSAGE_BYTES - bytes + 1;
    let line = encode_request(Request::SealHold(ask(most))).unwrap();
    assert_eq!(line.len(), MAX_MESSAGE_BYTES);
    encode_request(Request::SealHold(ask(most + 1))).unwrap_err();
    drop(listener);
}
