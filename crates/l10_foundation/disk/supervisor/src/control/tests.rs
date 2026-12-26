use std::io::ErrorKind;
use std::os::unix::fs::{PermissionsExt as _, symlink};
use std::path::PathBuf;
use std::sync::Arc;

use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::*;
use crate::stand_in::{Rig, own_uid};
use pplx_space_disk_record::WriteFile;

/// A limit that no test reaches.
const LONG: Duration = Duration::from_secs(20);

struct Says(Health);

#[async_trait]
impl ControlHandler for Says {
    async fn handle(&self, request: Request) -> Answer {
        match request {
            Request::Health => Answer::Health(self.0.clone()),
            Request::Stop => Answer::Stopped,
            Request::Rest => Answer::HoldsWrites,
            Request::SealHold(_) | Request::SealSwitch(_) | Request::SealGoOn(_) => {
                Answer::Refused(Refusal::UnknownVerb)
            }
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
        flush_failed: None,
        took_write: None,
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

async fn stop_from(answer: Vec<u8>) -> Result<(), ControlError> {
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

#[tokio::test]
async fn a_program_that_holds_writes_says_so_and_an_empty_one_rests() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let (written, empty) = (rig.spec(1), rig.spec(2));
    for spec in [&written, &empty] {
        supervisor.serve(spec.clone()).await.unwrap();
    }
    let rest = async |volume| {
        let socket = rig.config.socket_of(volume);
        SocketControl.rest(&socket, LONG).await.unwrap()
    };
    let program = rig.host.stand_in(written.id);
    assert!(program.guest_write());
    assert_eq!(rest(written.id).await, RestAnswer::HoldsWrites);
    // Nothing changed: it takes the next write too.
    assert!(program.guest_write());
    let program = rig.host.stand_in(empty.id);
    let resting = RestAnswer::Resting {
        write: empty.write.id,
    };
    assert_eq!(rest(empty.id).await, resting);
    assert!(!program.guest_write());
    // Asked again, it says the same.
    assert_eq!(rest(empty.id).await, resting);
}

/// A fill from before the request.
struct Before;

#[async_trait]
impl Control for Before {
    async fn health(&self, _: &Path, _: Duration) -> Result<Health, ControlError> {
        Err(ControlError::Closed)
    }

    async fn stop(&self, _: &Path, _: Duration) -> Result<(), ControlError> {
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
            .seal_hold(&socket, SealHold { seal, write }, LONG)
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

#[test]
fn the_lines_of_a_seal_are_these_bytes_and_are_read_back() {
    let (write, next) = (Uuid::from_u128(1), Uuid::from_u128(2));
    let seal = Uuid::from_u128(3);
    let id = |number: u8| format!(r#""00000000-0000-0000-0000-00000000000{number}""#);
    let (one, two, three) = (id(1), id(2), id(3));
    let requests = [
        (
            Request::SealHold(SealHold { seal, write }),
            format!(r#"{{"version":1,"verb":"seal_hold","seal":{three},"write":{one}}}"#),
        ),
        (
            Request::SealSwitch(SealSwitch {
                seal,
                write,
                coming: coming(2),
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
        })
    };
    let lengths = r#""length":3,"index_length":4,"virtual_size":5"#;
    let mut answers = vec![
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
            }),
            format!(
                r#"{{"version":1,"answer":"seal_switched","seal":{three},"write":{one},"length":3,"coming":{two}}}"#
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
    ] {
        let text = format!(r#"{{"version":1,"answer":"seal_refused","refusal":"{name}"}}"#);
        answers.push((Answer::SealRefused(refusal), text));
    }
    for (answer, text) in answers {
        assert_eq!(encode_answer(&answer).unwrap(), line(&text));
        assert_eq!(decode_answer(&line(&text)).unwrap(), answer);
    }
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

/// A served volume, its program's socket and its write file.
async fn sealable() -> (Rig, crate::Supervisor, Uuid, PathBuf, Uuid) {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let socket = rig.config.socket_of(spec.id);
    (rig, supervisor, spec.id, socket, spec.write.id)
}

#[tokio::test]
async fn a_program_holds_writes_from_the_hold_to_the_go_on_and_repeats_its_first_answers() {
    let (rig, _supervisor, volume, socket, write) = sealable().await;
    let program = rig.host.stand_in(volume);
    assert!(program.guest_write());
    let seal = Uuid::from_u128(9);
    let hold = async || {
        let asked = SocketControl.seal_hold(&socket, SealHold { seal, write }, LONG);
        asked.await.unwrap()
    };
    let switch = async |number| {
        let coming = coming(number);
        let ask = SealSwitch {
            seal,
            write,
            coming,
        };
        SocketControl.seal_switch(&socket, ask, LONG).await.unwrap()
    };
    let go_on = async || {
        let asked = SocketControl.seal_go_on(&socket, SealGoOn { seal, write }, LONG);
        asked.await.unwrap()
    };
    assert_eq!(switch(2).await, Err(SealRefusal::NotHeld));
    let held = hold().await.unwrap();
    assert_eq!(held.took_write, Some(true));
    assert!(!program.guest_write());

    let switched = switch(2).await.unwrap();
    assert_eq!(switched.coming, coming(2).id);
    assert!(switched.length > held.length);
    assert!(!program.guest_write());
    // The repeats: the first answer, and nothing done twice.
    assert_eq!(hold().await, Ok(held));
    assert_eq!(switch(2).await, Ok(switched));
    assert_eq!(switch(3).await, Err(SealRefusal::OtherFile));

    let going = go_on().await.unwrap();
    assert_eq!(going.current, coming(2).id);
    assert_eq!(go_on().await, Ok(going));
    assert!(program.guest_write());
    // The go-on closed the seal ID.
    assert_eq!(hold().await, Err(SealRefusal::NotHeld));
    assert_eq!(switch(2).await, Err(SealRefusal::NotHeld));
}

#[tokio::test]
async fn a_go_on_closes_a_seal_that_the_program_never_saw_and_releases_no_other() {
    let (rig, _supervisor, volume, socket, write) = sealable().await;
    let program = rig.host.stand_in(volume);
    let (held, late) = (Uuid::from_u128(8), Uuid::from_u128(9));
    let hold = async |seal| {
        let asked = SocketControl.seal_hold(&socket, SealHold { seal, write }, LONG);
        asked.await.unwrap()
    };
    hold(held).await.unwrap();
    let go_on = SealGoOn { seal: late, write };
    let going = SocketControl.seal_go_on(&socket, go_on, LONG).await;
    assert_eq!(going.unwrap().map(|going| going.current), Ok(write));
    assert!(!program.guest_write());
    assert_eq!(hold(late).await, Err(SealRefusal::NotHeld));
}

#[tokio::test]
async fn a_switch_that_was_undone_goes_on_with_the_old_file_and_a_failed_one_never() {
    for (refusal, goes_on) in [(SealRefusal::Undone, true), (SealRefusal::Failed, false)] {
        let (rig, _supervisor, volume, socket, write) = sealable().await;
        let program = rig.host.stand_in(volume);
        program.refuse_switch(refusal);
        let seal = Uuid::from_u128(9);
        let held = SocketControl.seal_hold(&socket, SealHold { seal, write }, LONG);
        held.await.unwrap().unwrap();
        let ask = SealSwitch {
            seal,
            write,
            coming: coming(2),
        };
        let switched = SocketControl.seal_switch(&socket, ask, LONG);
        assert_eq!(switched.await.unwrap(), Err(refusal));
        let going = SocketControl.seal_go_on(&socket, SealGoOn { seal, write }, LONG);
        let going = going.await.unwrap();
        assert_eq!(
            going.map(|going| going.current).ok(),
            goes_on.then_some(write)
        );
        assert_eq!(program.guest_write(), goes_on);
    }
}
