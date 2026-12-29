use super::*;
use futures_util::StreamExt;

fn record() -> Arc<Record> {
    Arc::new(Record {
        id: ProcessId::default(),
        request: None,
        state: Mutex::new(State {
            info: Some(ProcessInfo {
                pid: 42,
                ..Default::default()
            }),
            primary: Some(0),
            ..Default::default()
        }),
        notify: Arc::default(),
        consumed: Condvar::new(),
        output_limit: OUTPUT_CHUNK_BYTES + std::mem::size_of::<process_event::Event>(),
        job: Mutex::default(),
        stdin: Mutex::default(),
        input: Arc::new(Semaphore::new(1)),
        readers: Arc::new(Semaphore::new(4)),
    })
}
fn chunk(byte: u8) -> process_event::Event {
    process_event::Event::Stdout(ProcessOutput {
        data: vec![byte; OUTPUT_CHUNK_BYTES],
        offset: None,
    })
}

#[tokio::test]
async fn attached_output_is_backpressured_and_detach_releases_the_producer() {
    let record = record();
    let mut stream = record.clone().stream(Some(0), false, true).await.unwrap();
    record.output(chunk(1));
    let producer_record = record.clone();
    let producer = std::thread::spawn(move || {
        producer_record.output(chunk(2));
        producer_record.output(chunk(3));
    });
    // Started is separate from output. Consuming output frees its retention slot.
    stream.next().await.unwrap().unwrap();
    let event = stream.next().await.unwrap().unwrap();
    assert!(matches!(event.event, Some(process_event::Event::Stdout(ref o)) if o.data[0] == 1));
    drop(stream);
    tokio::time::timeout(
        Duration::from_secs(5),
        tokio::task::spawn_blocking(move || producer.join()),
    )
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    let state = record.state.lock().unwrap();
    assert!(state.bytes <= record.output_limit);
    assert_eq!(state.first, 2);
}

// A repeated start of a created process is told what the Unix guest tells
// it, whichever of the two records answers.
#[test]
fn a_repeated_start_says_where_the_first_one_stands() {
    let record = record();
    assert_eq!(record.repeated_start().code(), tonic::Code::AlreadyExists);
    record.state.lock().unwrap().info = None;
    assert_eq!(record.repeated_start().code(), tonic::Code::Unavailable);
    record.close(Status::internal("refused"), ProcessState::Refused);
    assert_eq!(
        record.repeated_start().code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        record.state.lock().unwrap().closed,
        Some(ProcessState::Refused)
    );
}

#[test]
fn signal_validation_distinguishes_malformed_and_unsupported_requests() {
    for (signal, expected) in [
        (9, None),
        (15, Some(tonic::Code::FailedPrecondition)),
        (0, Some(tonic::Code::InvalidArgument)),
        (-1, Some(tonic::Code::InvalidArgument)),
        (65, Some(tonic::Code::InvalidArgument)),
    ] {
        assert_eq!(
            require_supported_signal(signal).err().map(|e| e.code()),
            expected
        );
    }
}

#[test]
fn start_requires_replay_identity_and_bounded_nul_free_tag_before_admission() {
    let mut request = StartRequest::default();
    assert_eq!(
        start_key(&request).unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    request.idempotency_key = Some("synthetic-start".into());
    for (tag, valid) in [
        (None, true),
        (Some("x".repeat(4096)), true),
        (Some("x".repeat(4097)), false),
        (Some("tag\0suffix".into()), false),
    ] {
        request.tag = tag;
        match start_key(&request) {
            Ok(_) => assert!(valid),
            Err(error) => {
                assert!(!valid);
                assert_eq!(error.code(), tonic::Code::InvalidArgument);
            }
        }
    }
}

#[test]
fn oversized_output_fails_without_eviction_or_spinning() {
    let mut record = record();
    Arc::get_mut(&mut record).unwrap().output_limit = 1;
    record.output(chunk(1));
    let state = record.state.lock().unwrap();
    assert_eq!(
        state.error.as_ref().unwrap().code(),
        tonic::Code::ResourceExhausted
    );
    assert!(state.output.is_empty());
    assert_eq!(state.first, 0);
}

#[tokio::test]
async fn retained_cursor_reattachment_reclaims_backpressure_without_observer_takeover() {
    for retried_start in [false, true] {
        let record = record();
        let first = record.clone().stream(Some(0), false, true).await.unwrap();
        drop(first);
        record.output(chunk(7));
        let mut replacement = record
            .clone()
            .stream(Some(0), false, retried_start)
            .await
            .unwrap();
        assert_eq!(
            record.state.lock().unwrap().primary,
            Some(0),
            "reattachment must protect its retained cursor before returning"
        );
        let observer = record.clone().stream(None, false, false).await.unwrap();
        drop(observer);
        assert_eq!(
            record.state.lock().unwrap().primary,
            Some(0),
            "an observer cannot release the primary reader"
        );
        replacement.next().await.unwrap().unwrap();
        replacement.next().await.unwrap().unwrap();
        assert_eq!(record.state.lock().unwrap().primary, Some(1));
        drop(replacement);
        assert!(
            record
                .clone()
                .stream(Some(999), false, retried_start)
                .await
                .is_err()
        );
        assert_eq!(
            record.state.lock().unwrap().primary,
            None,
            "invalid cursors cannot block the producer"
        );
        let final_reader = record.clone().stream(Some(1), false, false).await.unwrap();
        assert_eq!(record.state.lock().unwrap().primary, Some(1));
        drop(final_reader);
    }
}

#[test]
fn an_evicted_start_keeps_its_id_and_key_claimed_until_retention_ends() {
    let mut records = Records::default();
    let id = |n: usize| ProcessId::parse(format!("process-{n}")).unwrap();
    let key = |n: usize| IdempotencyKey::parse(format!("key-{n}")).unwrap();
    let now = Instant::now();
    for n in 0..=EVICTED_START_LIMIT {
        records.processes.insert(id(n), record());
        records.keys.insert(key(n), id(n));
        records.remove_ended(&id(n), now);
    }
    let failed = EVICTED_START_LIMIT + 2;
    let unlaunched = record();
    unlaunched.state.lock().unwrap().info = None;
    records.processes.insert(id(failed), unlaunched);
    records.keys.insert(key(failed), id(failed));
    records.remove_ended(&id(failed), now);
    assert!(records.processes.is_empty() && records.keys.is_empty());
    let last = EVICTED_START_LIMIT;
    let unused = EVICTED_START_LIMIT + 1;
    for (process, start_key, evicted) in [
        (last, unused, true),
        (unused, last, true),
        (unused, unused, false),
        // It never launched, so a retry may run it.
        (failed, failed, false),
        // Forgotten: the bound keeps the most recent evictions.
        (0, 0, false),
    ] {
        assert_eq!(
            records.was_evicted(&id(process), Some(&key(start_key))),
            evicted,
            "process {process}, key {start_key}"
        );
        // A created process has no key: only its ID is claimed.
        assert_eq!(
            records.was_evicted(&id(process), None),
            evicted && process == last,
            "process {process}"
        );
        assert_eq!(
            records.id_was_evicted(&id(process)),
            evicted && process == last,
            "process {process}"
        );
    }
    for start in &mut records.evicted {
        start.ended = now.checked_sub(PROCESS_RETENTION).unwrap();
    }
    assert!(!records.was_evicted(&id(last), Some(&key(last))));
}
