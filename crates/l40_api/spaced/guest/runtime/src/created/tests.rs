use super::*;

fn request(command: &str) -> StartRequest {
    StartRequest {
        command: vec![command.into()],
        ..Default::default()
    }
}

fn state(created: &Mutex<Created>, id: &str, now: Instant) -> Option<(ProcessState, bool)> {
    lock(created)
        .inspect(id, now)
        .map(|found| (found.state(), found.kill_requested))
}

#[test]
fn a_record_starts_once_and_a_kill_during_its_start_is_remembered() {
    let created = Arc::new(Mutex::new(Created::default()));
    let now = Instant::now();
    lock(&created)
        .create("a".into(), request("true"), now)
        .unwrap();
    assert_eq!(
        state(&created, "a", now),
        Some((ProcessState::Created, false))
    );
    assert!(lock(&created).has_records(now));

    let (taken, launch) = Launch::begin(&created, "a", now).unwrap();
    assert_eq!(taken, request("true"));
    // A second start cannot take it, and reading it changes nothing.
    assert_eq!(
        Launch::begin(&created, "a", now)
            .map(drop)
            .unwrap_err()
            .code(),
        tonic::Code::Unavailable
    );
    assert_eq!(
        state(&created, "a", now),
        Some((ProcessState::Starting, false))
    );
    // The kill is accepted, and handed to whoever publishes the process.
    assert!(lock(&created).kill("a", now).unwrap());
    assert_eq!(
        state(&created, "a", now),
        Some((ProcessState::Starting, true))
    );
    assert!(launch.published());
    // The platform registry answers for the ID from here.
    assert_eq!(state(&created, "a", now), None);
    assert!(!lock(&created).kill("a", now).unwrap() && !lock(&created).has_records(now));
    assert_eq!(
        Launch::begin(&created, "a", now)
            .map(drop)
            .unwrap_err()
            .code(),
        tonic::Code::NotFound
    );
}

#[test]
fn a_closed_record_never_starts_and_says_why_until_it_is_forgotten() {
    let created = Arc::new(Mutex::new(Created::default()));
    let now = Instant::now();
    for id in [
        "cancelled",
        "expired",
        "refused",
        "aborted",
        "undecided",
        "killed",
    ] {
        lock(&created)
            .create(id.into(), request("true"), now)
            .unwrap();
    }
    assert!(lock(&created).kill("cancelled", now).unwrap());
    drop(Launch::begin(&created, "refused", now).unwrap());
    let (_, mut launch) = Launch::begin(&created, "aborted", now).unwrap();
    assert!(launch.dispatched());
    drop(launch);
    // The operating system refusing the command takes the doubt back.
    let (_, mut launch) = Launch::begin(&created, "undecided", now).unwrap();
    assert!(launch.dispatched());
    launch.refused();
    drop(launch);
    // A kill that comes before the command is dispatched keeps it from running.
    let (_, mut launch) = Launch::begin(&created, "killed", now).unwrap();
    assert!(lock(&created).kill("killed", now).unwrap());
    assert!(!launch.dispatched());
    drop(launch);
    let expiry = now + START_WAIT;
    // The expired record is first read late: it is kept from its expiry,
    // not from when it was read.
    let read_late = expiry + CLOSED_RETENTION / 2;
    for (id, at, closed) in [
        ("cancelled", now, ProcessState::Cancelled),
        ("refused", now, ProcessState::Refused),
        ("aborted", now, ProcessState::Aborted),
        ("undecided", now, ProcessState::Refused),
        ("killed", now, ProcessState::Cancelled),
        ("expired", read_late, ProcessState::Expired),
    ] {
        assert_eq!(state(&created, id, at), Some((closed, false)), "{id}");
        assert_eq!(
            Launch::begin(&created, id, at)
                .map(drop)
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition,
            "{id}"
        );
        // A kill of a closed record changes nothing. Only an aborted one
        // refuses it: its command may still run.
        let killed = lock(&created).kill(id, at).map_err(|status| status.code());
        let aborted = Err(tonic::Code::FailedPrecondition);
        assert_eq!(
            killed,
            if id == "aborted" { aborted } else { Ok(true) },
            "{id}"
        );
        assert_eq!(state(&created, id, at), Some((closed, false)), "{id}");
    }
    // A closed record holds an agent restart back until it is forgotten.
    assert!(lock(&created).has_records(read_late));
    assert_eq!(state(&created, "expired", expiry + CLOSED_RETENTION), None);
    assert!(!lock(&created).has_records(expiry + CLOSED_RETENTION));
}

#[test]
fn waiting_records_are_bounded_by_count_and_by_what_they_hold() {
    let mut created = Created::default();
    let now = Instant::now();
    for index in 0..WAITING_LIMIT {
        created
            .create(index.to_string(), request("true"), now)
            .unwrap();
    }
    let full = created.create("over".into(), request("true"), now);
    assert_eq!(full.unwrap_err().code(), tonic::Code::ResourceExhausted);
    // Cancelling frees a place, and closed records are bounded separately.
    assert!(created.kill("0", now).unwrap());
    created.create("next".into(), request("true"), now).unwrap();

    let mut created = Created::default();
    let large = request(&"x".repeat(WAITING_BYTES_LIMIT / 4));
    for index in 0..3 {
        created
            .create(index.to_string(), large.clone(), now)
            .unwrap();
    }
    let full = created.create("over".into(), large.clone(), now);
    assert_eq!(full.unwrap_err().code(), tonic::Code::ResourceExhausted);
    // A start releases what its record held.
    let created = Arc::new(Mutex::new(created));
    drop(Launch::begin(&created, "0", now).unwrap());
    lock(&created).create("next".into(), large, now).unwrap();
}

#[test]
fn a_created_process_takes_its_identity_from_the_guest() {
    for (process_id, idempotency_key) in [(Some("a"), None), (None, Some("key"))] {
        let refused = process(CreateProcessRequest {
            process: Some(StartRequest {
                process_id: process_id.map(Into::into),
                idempotency_key: idempotency_key.map(Into::into),
                ..request("true")
            }),
        });
        assert_eq!(refused.unwrap_err().code(), tonic::Code::InvalidArgument);
    }
    assert_eq!(
        process(CreateProcessRequest { process: None })
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );
}
