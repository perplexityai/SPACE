use pplx_space_accounts::JobId;
use pplx_space_snapshot_model::LocalArtifactId;

use super::*;

pub(crate) fn job_fixture(kind: &str, payload: String) -> Job {
    Job {
        job_id: JobId::new(),
        kind: kind.to_string(),
        status: "running".to_string(),
        payload,
        subject_id: None,
        dedup_key: None,
        failure: None,
        attempts: 1,
        max_attempts: 5,
        bytes_processed: 0,
        error: None,
        created_at: "now".to_string(),
        started_at: Some("now".to_string()),
        completed_at: None,
        traceparent: None,
        lease_owner: None,
        priority: Default::default(),
    }
}

/// The executor a service's worker runs over `db`, for a test that runs an
/// attempt itself, as the worker would with a job it read earlier. Its
/// retained sources are absent.
pub(crate) fn executor_for_test(
    db: crate::db::SharedConnection,
    drain_state: std::sync::Arc<crate::service::drain::DrainState>,
    node_manager: crate::node_manager_transport::NodeManagerConnector,
    volume_manager_socket: std::path::PathBuf,
) -> SnapshotUploadExecutor {
    SnapshotUploadExecutor {
        db,
        drain_state,
        retained_source_inspector: std::sync::Arc::new(crate::retained_source::FakeInspector::new(
            crate::retained_source::RetainedSourceCheck::Absent,
        )),
        node_manager,
        volume_manager_socket,
    }
}

#[tokio::test]
async fn upload_executor_converges_unstaged_metadata_failure() {
    let staging = tempfile::tempdir().unwrap();
    let metadata_dir = staging.path().join("metadata");
    std::fs::create_dir(&metadata_dir).unwrap();
    let mut payload =
        reclaim_fixture_payload("01939e3e-eeee-7000-8000-000000000020", "/unused".into());
    payload.includes_metadata_job = false;
    payload.metadata_staging_dir = Some(metadata_dir.clone());
    let executor = SnapshotUploadExecutor {
        db: crate::db::SharedConnection::new(open_backfill_test_db()),
        drain_state: crate::service::tests::closed_drain_for_test(),
        node_manager: crate::node_manager_transport::fake::unbound_in_absent_dir(),
        volume_manager_socket: absent_volume_manager_socket(),
        retained_source_inspector: std::sync::Arc::new(crate::retained_source::FakeInspector::new(
            crate::retained_source::RetainedSourceCheck::Absent,
        )),
    };
    let job = job_fixture(
        SNAPSHOT_UPLOAD_JOB_KIND,
        serde_json::to_string(&payload).unwrap(),
    );
    let error = executor
        .execute(&job, tokio_util::sync::CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(error, JobError::Permanent(_)));
    assert!(error.message().contains("staged metadata"));
    assert!(
        !metadata_dir.exists(),
        "terminal failure must run convergence cleanup"
    );
}

// The schedule `poll_artifact_job` probes on: soon after a completion, and
// at a bounded rate through a long transfer. The probing itself needs a
// volume-manager and is covered by the transfer tests.
#[test]
fn the_artifact_poll_schedule_notices_completion_promptly_and_bounds_probes() {
    // Probe times after submission, for the first minute of a transfer.
    let mut probes = vec![Duration::ZERO];
    let mut interval = ARTIFACT_POLL_INITIAL;
    while *probes.last().unwrap() < Duration::from_secs(60) {
        let next = *probes.last().unwrap() + interval;
        probes.push(next);
        interval = next_artifact_poll_interval(interval);
    }
    // A transfer that completes at any moment is seen by the next probe.
    let lateness = |done: Duration| *probes.iter().find(|probe| **probe >= done).unwrap() - done;
    assert!(lateness(Duration::from_millis(50)) <= Duration::from_millis(100));
    for ms in (0..60_000).step_by(37) {
        assert!(
            lateness(Duration::from_millis(ms)) <= ARTIFACT_POLL_MAX,
            "completion at {ms}ms is noticed within the probe cap"
        );
    }
    assert!(
        probes.len() <= 125,
        "a minute-long transfer is probed {} times",
        probes.len()
    );
}

#[tokio::test]
async fn cancelled_transfer_poll_yields_before_connecting() {
    let cancellation = tokio_util::sync::CancellationToken::new();
    cancellation.cancel();

    let error = wait_for_artifact_job(
        &absent_volume_manager_socket(),
        "sandbox",
        &JobId::new(),
        cancellation,
    )
    .await
    .unwrap_err();

    assert!(matches!(error, JobError::YieldedForRestart));
}

#[tokio::test(start_paused = true)]
async fn stalled_transfer_probe_is_bounded_without_cancelling_remote_work() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let channel = tonic::transport::Endpoint::from_shared(format!(
        "http://{}",
        listener.local_addr().unwrap(),
    ))
    .unwrap()
    .connect_lazy();
    let client = pplx_space_volmgr_client::VolumeManagerClient::new(
        pplx_space_common_grpc::trace_grpc_client_transport(channel),
    );
    let cancellation = tokio_util::sync::CancellationToken::new();
    let probe = tokio::spawn(poll_artifact_job(
        "sandbox",
        JobId::new(),
        client,
        cancellation.clone(),
    ));
    // Accept the connection but never answer its HTTP/2 handshake or request.
    let (_connection, _) = listener.accept().await.unwrap();
    tokio::time::advance(TRANSFER_PROBE_TIMEOUT).await;
    assert!(matches!(probe.await.unwrap(), Err(JobError::Retriable(_))));
    assert!(
        !cancellation.is_cancelled(),
        "a failed observation must not cancel durable transfer work"
    );
}

fn completed_transfer(bytes: u64) -> pplx_space_volmgr_client::proto::GetTransferJobResponse {
    pplx_space_volmgr_client::proto::GetTransferJobResponse {
        job: Some(pplx_space_volmgr_client::proto::TransferJob {
            status: TransferJobStatus::Completed as i32,
            bytes_transferred: bytes,
            ..Default::default()
        }),
    }
}

#[tokio::test(start_paused = true)]
async fn transfer_poll_waits_through_a_volume_manager_restart() {
    let started = tokio::time::Instant::now();
    let restart = Duration::from_secs(120);
    let probes = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));

    let observation = poll_artifact_job_with(
        "sandbox",
        JobId::new(),
        {
            let probes = std::sync::Arc::clone(&probes);
            move || {
                probes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let restarting = started.elapsed() < restart;
                async move {
                    if restarting {
                        Err(tonic::Status::unavailable(
                            "Connection refused (os error 111)",
                        ))
                    } else {
                        Ok(completed_transfer(42))
                    }
                }
            }
        },
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .expect("the transfer completes once volume-manager is back");

    assert_eq!(observation.bytes, 42);
    assert!(started.elapsed() >= restart);
    assert!(probes.load(std::sync::atomic::Ordering::SeqCst) > 2);
}

#[tokio::test(start_paused = true)]
async fn transfer_poll_retries_the_upload_once_volume_manager_stays_unreachable() {
    let started = tokio::time::Instant::now();

    let error = poll_artifact_job_with(
        "sandbox",
        JobId::new(),
        || async {
            Err(tonic::Status::unavailable(
                "Connection refused (os error 111)",
            ))
        },
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap_err();

    assert!(matches!(error, JobError::Retriable(_)), "{error:?}");
    assert!(started.elapsed() >= pplx_space_volmgr_client::VOLUME_MANAGER_RESTART_BUDGET);
    assert!(
        started.elapsed()
            < pplx_space_volmgr_client::VOLUME_MANAGER_RESTART_BUDGET + Duration::from_secs(5)
    );
}

#[tokio::test(start_paused = true)]
async fn transfer_poll_treats_a_missing_volume_manager_socket_as_a_restart() {
    let started = tokio::time::Instant::now();

    let error = wait_for_artifact_job(
        &absent_volume_manager_socket(),
        "sandbox",
        &JobId::new(),
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .unwrap_err();

    assert!(matches!(error, JobError::Retriable(_)), "{error:?}");
    assert!(started.elapsed() >= pplx_space_volmgr_client::VOLUME_MANAGER_RESTART_BUDGET);
}

#[test]
fn refund_interrupted_running_attempts_only_touches_running_snapshot_upload_jobs() {
    let conn = crate::db::Connection::open_in_memory();
    conn.execute_batch(
        "CREATE TABLE jobs (
             job_id          TEXT PRIMARY KEY,
             kind            TEXT NOT NULL,
             status          TEXT NOT NULL DEFAULT 'pending',
             payload         TEXT NOT NULL DEFAULT '',
             subject_id      TEXT,
             dedup_key       TEXT,
             error_kind      TEXT,
             attempts        INTEGER NOT NULL DEFAULT 0,
             max_attempts    INTEGER NOT NULL DEFAULT 5,
             bytes_processed INTEGER NOT NULL DEFAULT 0,
             error           TEXT,
             created_at      TEXT NOT NULL DEFAULT (datetime('now')),
             started_at      TEXT,
             completed_at    TEXT,
             next_attempt_at TEXT
         );",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO jobs (job_id, kind, status, attempts) VALUES
         ('snapshot-running', 'snapshot_upload', 'running', 3),
         ('snapshot-pending', 'snapshot_upload', 'pending', 3),
         ('other-running', 'future_job', 'running', 3),
         ('snapshot-zero', 'snapshot_upload', 'running', 0)",
        [],
    )
    .unwrap();

    let refunded = refund_interrupted_running_attempts(&conn).unwrap();

    assert_eq!(refunded, 1);
    let attempts = |job_id: &str| -> i32 {
        conn.query_row(
            "SELECT attempts FROM jobs WHERE job_id = ?1",
            crate::db::fixture::params![job_id],
            |row| row.get(0),
        )
        .unwrap()
    };
    assert_eq!(attempts("snapshot-running"), 2);
    assert_eq!(attempts("snapshot-pending"), 3);
    assert_eq!(attempts("other-running"), 3);
    assert_eq!(attempts("snapshot-zero"), 0);
}

#[tokio::test]
async fn executor_rejects_non_snapshot_upload_job_kind() {
    let executor = SnapshotUploadExecutor {
        db: crate::db::SharedConnection::new(crate::db::Connection::open_in_memory()),
        drain_state: std::sync::Arc::new(crate::service::drain::DrainState::default()),
        node_manager: crate::node_manager_transport::fake::unbound_in_absent_dir(),
        volume_manager_socket: absent_volume_manager_socket(),
        retained_source_inspector: std::sync::Arc::new(crate::retained_source::FakeInspector::new(
            crate::retained_source::RetainedSourceCheck::Absent,
        )),
    };
    let job = job_fixture("future_sbx_mgr_job", "{}".to_string());

    let err = executor
        .execute(&job, tokio_util::sync::CancellationToken::new())
        .await
        .unwrap_err();

    assert_eq!(
        err.kind(),
        pplx_space_common_jobs::JobFailureKind::Permanent
    );
    assert_eq!(
        err.message(),
        "unsupported snapshot-upload worker job kind: future_sbx_mgr_job"
    );
}

#[tokio::test]
async fn executor_requires_begin_before_volume_staging() {
    let endpoint_name = pplx_space_node_api_client::cluster::CLUSTER_API_ENDPOINT_ENV;
    if !pplx_space_test_env::enter_test_process(&[(endpoint_name, None)]) {
        return;
    }
    let executor = SnapshotUploadExecutor {
        db: crate::db::SharedConnection::new(crate::db::Connection::open_in_memory()),
        drain_state: std::sync::Arc::new(crate::service::drain::DrainState::default()),
        node_manager: crate::node_manager_transport::fake::unbound_in_absent_dir(),
        volume_manager_socket: absent_volume_manager_socket(),
        retained_source_inspector: std::sync::Arc::new(crate::retained_source::FakeInspector::new(
            crate::retained_source::RetainedSourceCheck::Absent,
        )),
    };
    let artifact = "01939e3e-eeee-7000-8000-000000000022";
    let mut payload = reclaim_fixture_payload(artifact, "/space/cache/snapshot".into());
    payload.meta.execution = Some(
        pplx_space_execution_spec::SnapshotExecutionMetadata::new(
            pplx_space_execution_spec::ExecutionMetadata::initial_firecracker(
                std::env::consts::ARCH.parse().unwrap(),
                vec![],
            ),
        )
        .unwrap(),
    );
    let job = job_fixture(
        SNAPSHOT_UPLOAD_JOB_KIND,
        serde_json::to_string(&payload).unwrap(),
    );

    let result = executor
        .execute(&job, tokio_util::sync::CancellationToken::new())
        .await;

    let error = result.expect_err("missing ClusterApi must reject before volume staging");
    assert!(error.message().contains("cluster-api not configured"));
    assert!(!error.message().contains("vol-mgr"));
}

#[test]
fn sqlite_duration_separates_queue_and_transfer_timestamps() {
    // Arrange
    let created_at = "2026-08-14 12:00:00";
    let started_at = "2026-08-14 12:00:07";
    let completed_at = "2026-08-14 12:00:37";

    // Act
    let queue_ms = super::sqlite_duration_ms(created_at, started_at);
    let transfer_ms = super::sqlite_duration_ms(started_at, completed_at);

    // Assert
    assert_eq!(queue_ms, Some(7_000.0));
    assert_eq!(transfer_ms, Some(30_000.0));
}

#[test]
fn encrypted_delivery_metrics_follow_transfer_submission_order() {
    // Arrange
    let mut meta = reclaim_fixture_meta(None, None, None, None);
    meta.encrypted = true;

    // Act
    let artifact_tags = crate::snapshot_upload::upload_artifacts_for_meta(&meta)
        .iter()
        .map(|artifact| artifact.metric_tag())
        .collect::<Vec<_>>();

    // Assert
    assert_eq!(artifact_tags, ["snapshot.luks", "cow.luks", "metadata"]);
}

#[test]
fn finalise_total_excludes_metadata_for_new_payloads() {
    // New payloads poll four jobs: three VM artifacts + the trailing
    // metadata document. The finalisation total (persisted as
    // snapshots.size_bytes, "total compressed bytes of all VM
    // artifacts") must sum only the three VM jobs and drop the
    // metadata bytes.
    let polled = [10u64, 20, 30, 5]; // vmstate, memory, rootfs, metadata
    assert_eq!(vm_artifact_total_bytes(&polled, 3), 60);
}

#[test]
fn finalise_total_is_all_jobs_for_legacy_payloads() {
    // Legacy payloads poll only the three VM artifact jobs; metadata
    // is uploaded inline and excluded from the total by construction
    // (it is never in `polled`). The same `take(vm_artifact_count)`
    // therefore sums every polled job.
    let polled = [10u64, 20, 30];
    assert_eq!(vm_artifact_total_bytes(&polled, 3), 60);
}

#[test]
fn finalise_total_saturates_instead_of_overflowing() {
    let polled = [u64::MAX, 1];
    assert_eq!(vm_artifact_total_bytes(&polled, 2), u64::MAX);
}

fn open_backfill_test_db() -> crate::db::Connection {
    crate::db::test_conn()
}

#[test]
fn ready_backup_keeps_completed_evidence_when_bookkeeping_misses_execution_deadline() {
    #[derive(Clone)]
    struct ReadyBackupExecutor {
        executor: SnapshotUploadExecutor,
        phase: std::sync::Arc<tokio::sync::Notify>,
    }

    #[async_trait::async_trait]
    impl JobExecutor for ReadyBackupExecutor {
        async fn execute(
            &self,
            job: &Job,
            _cancellation: tokio_util::sync::CancellationToken,
        ) -> Result<i64, JobError> {
            let payload = job.payload_as()?;
            // Enter the production post-READY boundary near the final attempt's
            // deadline, without depending on external upload/finalize servers.
            self.phase.notify_one();
            tokio::time::sleep(Duration::from_secs(4)).await;
            self.phase.notify_one();
            Ok(self.executor.complete_ready_backup(&payload, 42))
        }
    }

    let artifact = "01939e3e-aaaa-7000-8000-000000000003";
    let conn = open_backfill_test_db();
    insert_artifact(&conn, artifact);
    let db = crate::db::SharedConnection::new(conn);
    let payload = reclaim_fixture_payload(artifact, "/unused".into());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .max_blocking_threads(1)
        .build()
        .unwrap();
    let (job, marker_missing, pruned, retained) = runtime.block_on(async {
        // Occupy the blocking pool while leaving SQLite available for the
        // worker's durable outcome. Bookkeeping cannot start before release.
        let (release, blocked) = std::sync::mpsc::channel();
        let (started, ready) = tokio::sync::oneshot::channel();
        let blocker = tokio::task::spawn_blocking(move || {
            started.send(()).unwrap();
            let _ = blocked.recv();
        });
        ready.await.unwrap();
        let phase = std::sync::Arc::new(tokio::sync::Notify::new());
        let worker = db.background_worker(
            ReadyBackupExecutor {
                executor: SnapshotUploadExecutor {
                    db: db.clone(),
                    drain_state: std::sync::Arc::new(crate::service::drain::DrainState::default()),
                    node_manager: crate::node_manager_transport::fake::unbound_in_absent_dir(),
                    volume_manager_socket: absent_volume_manager_socket(),
                    retained_source_inspector: std::sync::Arc::new(
                        crate::retained_source::FakeInspector::new(
                            crate::retained_source::RetainedSourceCheck::Absent,
                        ),
                    ),
                },
                phase: std::sync::Arc::clone(&phase),
            },
            WorkerConfig::new(1, Duration::from_secs(5), 1),
        );
        let id = worker
            .submit(
                SNAPSHOT_UPLOAD_JOB_KIND,
                &serde_json::to_string(&payload).unwrap(),
                None,
                None,
            )
            .unwrap();
        phase.notified().await;
        tokio::time::advance(Duration::from_secs(4)).await;
        phase.notified().await;
        tokio::time::advance(Duration::from_secs(1)).await;
        let job = worker
            .wait_for_job(&id, Duration::from_secs(10))
            .await
            .unwrap();
        let evidence = {
            let conn = db.lock().unwrap();
            let marker_missing = !backed_up(&conn, artifact, artifact);
            crate::db::test_fixtures::aged::job_completed_in_2000(&conn, &id.to_string());
            let pruned = pplx_space_common_jobs::db::prune_terminal_jobs(
                conn.raw(),
                Duration::from_secs(1),
                Duration::from_secs(1),
            )
            .unwrap();
            let retained = pplx_space_common_jobs::db::get_job(conn.raw(), &id)
                .unwrap()
                .is_some();
            (job, marker_missing, pruned, retained)
        };
        release.send(()).unwrap();
        blocker.await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !backed_up(&db.lock().unwrap(), artifact, artifact) && Instant::now() < deadline {
            tokio::task::yield_now().await;
        }
        evidence
    });
    // Runtime teardown joins the started writer and guarantees cleanup before
    // any assertion can fail; the readiness wait lets queued work start first.
    drop(runtime);
    assert_eq!(job.attempts, 1);
    assert_eq!(job.status, "completed");
    assert_eq!(job.bytes_processed, 42);
    assert!(marker_missing);
    assert_eq!(pruned, 0);
    assert!(
        retained,
        "completed job must protect missing-marker evidence"
    );
    assert!(backed_up(&db.lock().unwrap(), artifact, artifact));
}

#[tokio::test(start_paused = true)]
async fn maintenance_retries_failed_pruning_on_the_next_tick() {
    let conn = open_backfill_test_db();
    let job = insert_job(&conn, "completed", &payload_for("absent"));
    crate::db::test_fixtures::aged::every_job_completed_in_2000(&conn);
    conn.execute_batch(
        "CREATE TABLE prune_attempts (attempt INTEGER);
         CREATE TRIGGER fail_prune BEFORE DELETE ON jobs BEGIN
             INSERT INTO prune_attempts VALUES (1);
             SELECT RAISE(FAIL, 'injected pruning failure');
         END;",
    )
    .unwrap();
    let db = crate::db::SharedConnection::new(conn);
    let drain = std::sync::Arc::new(crate::service::drain::DrainState::default());
    let worker = build_worker(
        db.clone(),
        std::sync::Arc::clone(&drain),
        crate::node_manager_transport::fake::unbound_in_absent_dir(),
        absent_volume_manager_socket(),
        worker_config(),
    );
    let shutdown = tokio_util::sync::CancellationToken::new();
    let maintenance = tokio::spawn(run_maintenance(db.clone(), worker, drain, shutdown.clone()));

    // RAISE(FAIL) preserves the trigger's attempt witness, but not the delete.
    // Yield without advancing virtual time while the blocking pass finishes.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let attempts: i64 = db
            .lock()
            .unwrap()
            .query_row("SELECT COUNT(*) FROM prune_attempts", [], |row| row.get(0))
            .unwrap();
        if attempts > 0 {
            break;
        }
        assert!(Instant::now() < deadline, "first prune was not attempted");
        tokio::task::yield_now().await;
    }
    db.lock()
        .unwrap()
        .execute_batch("DROP TRIGGER fail_prune")
        .unwrap();
    tokio::time::advance(Duration::from_secs(60)).await;
    let deadline = Instant::now() + Duration::from_secs(5);
    let deleted = loop {
        if pplx_space_common_jobs::db::get_job(db.lock().unwrap().raw(), &job)
            .unwrap()
            .is_none()
        {
            break true;
        }
        if Instant::now() >= deadline {
            break false;
        }
        tokio::task::yield_now().await;
    };
    shutdown.cancel();
    maintenance.await.unwrap();
    assert!(
        deleted,
        "a failed prune must retry next tick, not next hour"
    );
}

#[test]
fn pruning_retains_failed_backup_marker_evidence_until_repaired() {
    let conn = open_backfill_test_db();
    let artifact = "01939e3e-aaaa-7000-8000-000000000001";
    let without_evidence = "01939e3e-aaaa-7000-8000-000000000002";
    insert_artifact(&conn, artifact);
    insert_artifact(&conn, without_evidence);
    let payload = reclaim_fixture_payload(artifact, "/unused".into());
    conn.execute_batch(
        "CREATE TRIGGER fail_backup_marker BEFORE UPDATE OF backup_completed_at
         ON local_artifacts BEGIN SELECT RAISE(FAIL, 'injected marker failure'); END;",
    )
    .unwrap();
    // The remote finalize has succeeded, but its local bookkeeping fails.
    assert!(stamp_backup_completed_and_reclaim_stream(&conn, &payload, "attempt", None).is_err());
    insert_job(&conn, "completed", &payload_for(artifact));
    insert_job(&conn, "completed", "not-json");
    insert_job(&conn, "completed", r#"{"meta":{}}"#);
    insert_job(&conn, "completed", &payload_for("absent"));
    crate::db::test_fixtures::aged::every_job_completed_in_2000(&conn);
    let prune = || {
        pplx_space_common_jobs::db::prune_terminal_jobs(
            conn.raw(),
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .unwrap()
    };
    assert_eq!(
        prune(),
        1,
        "only evidence for an absent artifact is disposable"
    );
    assert_eq!(
        backfill_backup_completed_markers(&conn, &mut BackupMarkerScan::default())
            .unwrap()
            .marker_write_failed,
        1
    );
    assert_eq!(
        prune(),
        0,
        "failed repair must not make evidence disposable"
    );
    conn.execute_batch("DROP TRIGGER fail_backup_marker")
        .unwrap();
    assert_eq!(
        backfill_backup_completed_markers(&conn, &mut BackupMarkerScan::default())
            .unwrap()
            .stamped,
        1
    );
    assert_eq!(
        prune(),
        1,
        "repair releases the completed job for ordinary retention"
    );
    assert!(
        !backed_up(&conn, without_evidence, without_evidence),
        "missing historical evidence never proves remote durability"
    );
}

#[test]
fn backup_marker_repair_bounds_discovery_and_advances_past_retained_evidence() {
    let conn = open_backfill_test_db();
    let artifact = "01939e3e-aaaa-7000-8000-000000000001";
    let inserted_later = "01939e3e-aaaa-7000-8000-000000000002";
    insert_artifact(&conn, artifact);
    insert_artifact(&conn, inserted_later);
    for _ in 0..BACKUP_MARKER_BATCH {
        insert_job(&conn, "completed", "not-json");
    }
    insert_job(&conn, "completed", &payload_for(artifact));
    let mut scan = BackupMarkerScan::default();
    let first = backfill_backup_completed_markers(&conn, &mut scan).unwrap();
    assert_eq!(first.examined, BACKUP_MARKER_BATCH);
    assert!(!backed_up(&conn, artifact, artifact));
    insert_job(&conn, "completed", &payload_for(inserted_later));
    let second = backfill_backup_completed_markers(&conn, &mut scan).unwrap();
    assert_eq!(second.examined, 1);
    assert_eq!(second.stamped, 1);
    assert!(
        !backed_up(&conn, inserted_later, inserted_later),
        "fresh inserts cannot extend the active sweep"
    );
    backfill_backup_completed_markers(&conn, &mut scan).unwrap();
    assert_eq!(
        backfill_backup_completed_markers(&conn, &mut scan)
            .unwrap()
            .stamped,
        1
    );
    assert!(backed_up(&conn, inserted_later, inserted_later));
}

/// The artifact `id`, a named snapshot of its own sandbox `id` with no backup
/// marker: a row an upload's bookkeeping stamps that no sandbox pins.
fn insert_artifact(conn: &crate::db::Connection, id: &str) {
    crate::db::publish_named_local_artifact(
        conn,
        id,
        id.parse().unwrap(),
        pplx_space_snapshot_model::ArtifactKind::Full,
        &"f-backup".parse().unwrap(),
        id,
    )
    .unwrap();
}

/// A snapshot-upload job carrying `payload`, submitted and, unless `pending`,
/// claimed and for `completed` completed, as the worker does; its id.
fn insert_job(conn: &crate::db::Connection, status: &str, payload: &str) -> JobId {
    use pplx_space_common_jobs::db;
    let job_id = JobId::new();
    db::insert_job(
        conn.raw(),
        db::InsertJob {
            job_id: &job_id,
            kind: SNAPSHOT_UPLOAD_JOB_KIND,
            payload,
            subject_id: Some("some-sandbox-id"),
            dedup_key: None,
            max_attempts: 5,
            traceparent: None,
            priority: Default::default(),
        },
    )
    .unwrap();
    let claimed = match status {
        "pending" => true,
        "running" => db::mark_job_running(conn.raw(), &job_id).unwrap(),
        "completed" => {
            db::mark_job_running(conn.raw(), &job_id).unwrap()
                && db::complete_job(conn.raw(), &job_id, 0).unwrap()
        }
        other => panic!("no worker leaves a job {other}"),
    };
    if !claimed {
        panic!("job {job_id} did not reach {status}");
    }
    job_id
}

fn payload_for(artifact_id: &str) -> String {
    format!(r#"{{"meta":{{"local_artifact_id":"{artifact_id}"}}}}"#)
}

fn reclaim_fixture_meta(
    rootfs_diff_format: Option<&str>,
    artifact_kind: Option<pplx_space_snapshot_model::ArtifactKind>,
    artifact_origin: Option<pplx_space_snapshot_model::ArtifactOrigin>,
    local_artifact_id: Option<LocalArtifactId>,
) -> SnapshotMeta {
    SnapshotMeta {
        version: 1,
        execution: None,
        sandbox_id: "sbx-reclaim".to_string(),
        size_bytes: 0,
        rootfs_size_bytes: None,
        created_at: "2026-06-11T00:00:00Z".to_string(),
        source: crate::snapshot_upload::SnapshotSource {
            runtime: "fc".to_string(),
            runtime_version: None,
            state_format_version: None,
            template_id: "seed".to_string(),
            content_hash: None,
            rootfs_size_mib: None,
            rootfs_version: None,
            kernel_version: None,
            kernel_digest: None,
            disk_io_max_operations_per_sec: None,
            disk_io_max_bandwidth_mib_per_sec: None,
        },
        sandbox: None,
        rootfs_diff_format: rootfs_diff_format.map(str::to_string),
        rootfs_send_source_id: None,
        encrypted: false,
        rootfs_encryption_source: None,
        local_artifact_id,
        artifact_kind,
        artifact_origin,
        artifact_snapshot_name: None,
    }
}

/// Reclaim is scoped to suspend-origin full artifacts whose rootfs
/// rode the btrfs-send codec and that carry the artifact identity
/// the gate proves against. Everything else — Full codec (keeps
/// `rootfs.ext4` for reupload/promotion), named snapshots, stop
/// disk artifacts, legacy payloads without an artifact id — is out
/// of scope.
#[test]
fn stream_reclaim_applies_only_to_pinned_btrfs_send_suspend_artifacts() {
    use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId};
    let id = LocalArtifactId::new();
    let btrfs = Some(crate::snapshot_upload::ROOTFS_DIFF_FORMAT_BTRFS_SEND_V1);

    assert!(stream_reclaim_applies(&reclaim_fixture_meta(
        btrfs,
        Some(ArtifactKind::Full),
        Some(ArtifactOrigin::Suspend),
        Some(id),
    )));

    // Full codec: out of scope.
    assert!(!stream_reclaim_applies(&reclaim_fixture_meta(
        None,
        Some(ArtifactKind::Full),
        Some(ArtifactOrigin::Suspend),
        Some(id),
    )));
    // Named snapshot origin: orthogonal to the suspend pin.
    assert!(!stream_reclaim_applies(&reclaim_fixture_meta(
        btrfs,
        Some(ArtifactKind::Full),
        Some(ArtifactOrigin::Snapshot),
        Some(id),
    )));
    // Stop-origin disk artifact: never carries a btrfs-send stream.
    assert!(!stream_reclaim_applies(&reclaim_fixture_meta(
        btrfs,
        Some(ArtifactKind::Disk),
        Some(ArtifactOrigin::Stop),
        Some(id),
    )));
    // Legacy payload without artifact identity: nothing to prove
    // the on-disk file against.
    assert!(!stream_reclaim_applies(&reclaim_fixture_meta(
        btrfs,
        Some(ArtifactKind::Full),
        Some(ArtifactOrigin::Suspend),
        None,
    )));
}

fn open_reclaim_test_db() -> crate::db::Connection {
    crate::db::test_conn()
}

/// A `suspended` sandbox pinning the suspend artifact its suspend published,
/// with no backup marker: its id and the artifact's.
fn insert_reclaim_sandbox(conn: &crate::db::Connection) -> (String, String) {
    let (id, artifact) =
        crate::db::test_fixtures::state_write_fixtures::insert_suspended_with_artifact(conn);
    (id, artifact.to_string())
}

/// [`reclaim_fixture_payload`] of `sandbox_id`'s upload of `artifact_id`.
fn reclaim_payload(
    sandbox_id: &str,
    artifact_id: &str,
    snapshot_dir: std::path::PathBuf,
) -> SnapshotUploadJobs {
    let mut payload = reclaim_fixture_payload(artifact_id, snapshot_dir);
    payload.meta.sandbox_id = sandbox_id.to_owned();
    payload
}

fn write_snapshot_dir_fixture(dir: &std::path::Path) {
    std::fs::create_dir_all(dir).unwrap();
    std::fs::write(dir.join("vmstate"), vec![0u8; 4]).unwrap();
    std::fs::write(dir.join("memory"), vec![0u8; 8]).unwrap();
    std::fs::write(dir.join("snapshot.json"), "{}").unwrap();
    std::fs::write(dir.join(ROOTFS_BTRFS_SEND_FILENAME), vec![0u8; 16]).unwrap();
}

pub(crate) fn reclaim_fixture_payload(
    artifact_id: &str,
    snapshot_dir: std::path::PathBuf,
) -> SnapshotUploadJobs {
    SnapshotUploadJobs {
        meta: reclaim_fixture_meta(
            Some(crate::snapshot_upload::ROOTFS_DIFF_FORMAT_BTRFS_SEND_V1),
            Some(pplx_space_snapshot_model::ArtifactKind::Full),
            Some(pplx_space_snapshot_model::ArtifactOrigin::Suspend),
            Some(artifact_id.parse().unwrap()),
        ),
        snapshot_id: "01939e3e-ffff-7000-8000-000000000001".to_string(),
        snapshot_dir,
        config: crate::snapshot_upload::SnapshotUploadConfig {
            bucket: "b".to_string(),
            region: "r".to_string(),
            key_prefix: String::new(),
            endpoint: None,
            path_style: false,
        },
        storage_uri: "s3://b/x".to_string(),
        job_ids: Vec::new(),
        metadata_staging_dir: None,
        includes_metadata_job: true,
        deferred_metadata: false,
        execution_generation: None,
        execution_generation_names_capture: false,
        failure_scope: Default::default(),
        superseded: false,
        push_priority: 0,
    }
}

#[test]
fn submitted_transfer_ids_replace_the_durable_prepared_intent() {
    let conn = open_backfill_test_db();
    let artifact = "01939e3e-eeee-7000-8000-000000000020";
    let mut payload = reclaim_fixture_payload(artifact, "/space/cache/snapshot".into());
    let prepared_json = serde_json::to_string(&payload).unwrap();
    let pending = insert_job(&conn, "pending", &prepared_json);
    let running = insert_job(&conn, "running", &prepared_json);
    payload.deferred_metadata = true;
    payload.meta.rootfs_send_source_id = Some(uuid::Uuid::now_v7());
    payload.job_ids = vec![JobId::new(), JobId::new(), JobId::new()];
    let db = crate::db::SharedConnection::new(conn);

    for job_id in [pending, running] {
        persist_submitted_transfer_ids(&db, &job_id, &payload).unwrap();

        let persisted = crate::db::read::cleanup_job(&db.lock().unwrap(), &job_id)
            .unwrap()
            .unwrap()
            .payload;
        let recovered: SnapshotUploadJobs = serde_json::from_str(&persisted).unwrap();
        assert_eq!(recovered.job_ids, payload.job_ids);
        assert!(recovered.deferred_metadata);
        assert_eq!(
            recovered.meta.rootfs_send_source_id,
            payload.meta.rootfs_send_source_id
        );
        // The second durable checkpoint includes metadata; a restart must
        // poll this handle instead of recreating the sidecar after teardown.
        let mut finalized = recovered;
        if job_id == running {
            crate::db::snapshot_upload_jobs::promote_active_upload(
                &db.lock().unwrap(),
                &job_id,
                crate::db::jobs::JobPriority::new(
                    pplx_space_volmgr_client::FOREGROUND_PUSH_PRIORITY,
                ),
            )
            .unwrap();
            priority::refresh(&db, &job_id, &mut finalized);
            // An unavailable hint mustn't undo promotion or fail the handoff.
            priority::refresh(&db, &JobId::new(), &mut finalized);
            assert_eq!(
                finalized.push_priority,
                pplx_space_volmgr_client::FOREGROUND_PUSH_PRIORITY
            );
        }
        finalized.job_ids.push(JobId::new());
        persist_submitted_transfer_ids(&db, &job_id, &finalized).unwrap();
        let saved = crate::db::read::cleanup_job(&db.lock().unwrap(), &job_id)
            .unwrap()
            .unwrap()
            .payload;
        let restarted: SnapshotUploadJobs = serde_json::from_str(&saved).unwrap();
        assert_eq!(restarted.job_ids, finalized.job_ids);
    }
}

#[test]
fn only_exact_prepared_intents_begin_in_the_worker() {
    let artifact = "01939e3e-eeee-7000-8000-000000000021";
    let mut prepared = reclaim_fixture_payload(artifact, "/space/cache/snapshot".into());
    prepared.meta.execution = Some(
        pplx_space_execution_spec::SnapshotExecutionMetadata::new(
            pplx_space_execution_spec::ExecutionMetadata::initial_firecracker(
                std::env::consts::ARCH.parse().unwrap(),
                vec![],
            ),
        )
        .unwrap(),
    );
    assert!(prepared_upload_requires_begin(&prepared));

    let mut legacy = prepared;
    legacy.meta.local_artifact_id = None;
    legacy.job_ids = vec![JobId::new()];
    assert!(!prepared_upload_requires_begin(&legacy));
}

/// Whether `sandbox_id`'s artifact row `artifact_id`, which must exist, has
/// its backup marker.
fn backed_up(conn: &crate::db::Connection, artifact_id: &str, sandbox_id: &str) -> bool {
    let (_, _, _, backed_up) =
        crate::db::local_artifact_leases::gc_checkout_evidence(conn, artifact_id, sandbox_id)
            .unwrap()
            .expect("the artifact row");
    backed_up
}

/// The combined bookkeeping step stamps the durability marker and
/// deletes exactly the uploaded stream, nothing else: `memory`,
/// `vmstate`, and the metadata sidecar — what same-node wake and
/// the recovery sniffers read — survive.
#[test]
fn bookkeeping_stamps_marker_and_deletes_only_the_stream() {
    let conn = open_reclaim_test_db();
    let (sandbox, artifact) = insert_reclaim_sandbox(&conn);
    let tmp = tempfile::tempdir().unwrap();
    let snapshot_dir = tmp.path().join("snapshot");
    write_snapshot_dir_fixture(&snapshot_dir);
    let payload = reclaim_payload(&sandbox, &artifact, snapshot_dir.clone());

    stamp_backup_completed_and_reclaim_stream(&conn, &payload, "backup-1", None).unwrap();

    assert!(backed_up(&conn, &artifact, &sandbox), "marker stamped");
    assert!(!snapshot_dir.join(ROOTFS_BTRFS_SEND_FILENAME).exists());
    assert!(snapshot_dir.join("memory").exists());
    assert!(snapshot_dir.join("vmstate").exists());
    assert!(snapshot_dir.join("snapshot.json").exists());
}

/// If the pin moved (a newer suspend published) the file at the
/// published path belongs to the newer artifact — whose backup may
/// not be durable yet — and must be kept. The marker for the
/// uploaded artifact still gets stamped: its backup IS durable.
#[test]
fn bookkeeping_keeps_the_stream_when_pin_moved() {
    let conn = open_reclaim_test_db();
    let uploaded = "01939e3e-eeee-7000-8000-000000000001";
    insert_artifact(&conn, uploaded);
    let (sandbox, _newer) = insert_reclaim_sandbox(&conn);
    let tmp = tempfile::tempdir().unwrap();
    let snapshot_dir = tmp.path().join("snapshot");
    write_snapshot_dir_fixture(&snapshot_dir);
    let payload = reclaim_payload(&sandbox, uploaded, snapshot_dir.clone());

    stamp_backup_completed_and_reclaim_stream(&conn, &payload, "backup-1", None).unwrap();

    assert!(backed_up(&conn, uploaded, uploaded), "marker stamped");
    assert!(snapshot_dir.join(ROOTFS_BTRFS_SEND_FILENAME).exists());
}

#[test]
fn disk_operation_backup_stamps_its_durability_marker() {
    let conn = open_reclaim_test_db();
    let artifact = "01939e3e-eeee-7000-8000-000000000010";
    insert_artifact(&conn, artifact);
    let tmp = tempfile::tempdir().unwrap();
    let snapshot_dir = tmp.path().join("snapshot");
    write_snapshot_dir_fixture(&snapshot_dir);
    let mut payload = reclaim_fixture_payload(artifact, snapshot_dir.clone());
    payload.meta.artifact_kind = Some(pplx_space_snapshot_model::ArtifactKind::Disk);

    stamp_backup_completed_and_reclaim_stream(&conn, &payload, "fork-backup-1", None).unwrap();

    assert!(backed_up(&conn, artifact, artifact), "marker stamped");
    assert!(snapshot_dir.join(ROOTFS_BTRFS_SEND_FILENAME).exists());
}

/// Any non-`suspended` state means a lifecycle operation owns the
/// sandbox (an in-flight suspend holds `suspending` until it
/// atomically publishes its new pin) — never delete under it, even
/// with a matching pin.
#[test]
fn bookkeeping_keeps_the_stream_when_not_suspended() {
    let conn = open_reclaim_test_db();
    // A teardown suspend that staged its capture pins it while `suspending`.
    let sandbox = pplx_space_sandbox_model::SandboxId::new();
    let artifact = crate::service::tests::service_tests::insert_stranded_teardown_suspend_sandbox(
        &conn,
        sandbox,
        pplx_space_sandbox_model::ExecutionGeneration::new(7).unwrap(),
    )
    .to_string();
    let tmp = tempfile::tempdir().unwrap();
    let snapshot_dir = tmp.path().join("snapshot");
    write_snapshot_dir_fixture(&snapshot_dir);
    let payload = reclaim_payload(&sandbox.to_string(), &artifact, snapshot_dir.clone());

    stamp_backup_completed_and_reclaim_stream(&conn, &payload, "backup-1", None).unwrap();

    assert!(snapshot_dir.join(ROOTFS_BTRFS_SEND_FILENAME).exists());
}

/// A gate-passing reclaim whose stream is already gone (prior
/// reclaim, manual cleanup) is benign, not an error — and the
/// marker still gets stamped.
#[test]
fn bookkeeping_tolerates_an_absent_stream() {
    let conn = open_reclaim_test_db();
    let (sandbox, artifact) = insert_reclaim_sandbox(&conn);
    let tmp = tempfile::tempdir().unwrap();
    let snapshot_dir = tmp.path().join("snapshot");
    std::fs::create_dir_all(&snapshot_dir).unwrap();
    let payload = reclaim_payload(&sandbox, &artifact, snapshot_dir);

    stamp_backup_completed_and_reclaim_stream(&conn, &payload, "backup-1", None).unwrap();

    assert!(backed_up(&conn, &artifact, &sandbox), "marker stamped");
}

/// The backfill must repair the two known gaps — artifacts
/// uploaded before `backup_completed_at` existed, and artifacts
/// whose best-effort stamp failed — while counting every other
/// payload shape into its own bucket and never touching
/// non-completed jobs.
#[test]
fn backfill_stamps_unmarked_artifacts_and_buckets_the_rest() {
    let conn = open_backfill_test_db();
    let unmarked = "01939e3e-aaaa-7000-8000-000000000001";
    let marked = "01939e3e-aaaa-7000-8000-000000000002";
    let pending_only = "01939e3e-aaaa-7000-8000-000000000003";
    let row_gone = "01939e3e-aaaa-7000-8000-000000000004";
    insert_artifact(&conn, unmarked);
    insert_artifact(&conn, marked);
    // A marker the upload's bookkeeping already stamped. Production reads it
    // only as set or unset, so the backfill's counts check that its stamp
    // skipped this artifact, not the stored value.
    crate::db::mark_local_artifact_backup_completed(&conn, marked).unwrap();
    insert_artifact(&conn, pending_only);

    insert_job(&conn, "completed", &payload_for(unmarked));
    insert_job(&conn, "completed", &payload_for(marked));
    insert_job(&conn, "completed", &payload_for(row_gone));
    insert_job(&conn, "completed", r#"{"meta":{}}"#);
    insert_job(&conn, "completed", "not-json");
    insert_job(&conn, "pending", &payload_for(pending_only));

    let report =
        backfill_backup_completed_markers(&conn, &mut BackupMarkerScan::default()).unwrap();
    assert_eq!(report.stamped, 1);
    assert_eq!(report.already_stamped, 1);
    assert_eq!(report.artifact_row_missing, 1);
    assert_eq!(report.payload_missing_artifact_id, 1);
    assert_eq!(report.malformed_payload, 1);
    assert_eq!(report.total_scanned(), 5);

    assert!(
        backed_up(&conn, unmarked, unmarked),
        "completed upload must be stamped"
    );

    // Pending job's artifact stays unmarked.
    assert!(
        !backed_up(&conn, pending_only, pending_only),
        "pending upload must not be stamped"
    );

    // Idempotent: a second run stamps nothing new.
    let second =
        backfill_backup_completed_markers(&conn, &mut BackupMarkerScan::default()).unwrap();
    assert_eq!(second.stamped, 0);
    assert_eq!(second.already_stamped, 2);
}

/// A retained artifact counts its stream until reclaim. Reclaim first switches
/// the sidecar to the retained image, then removes the stream; without the
/// image length it keeps both.
#[test]
fn bookkeeping_switches_a_retained_sidecar_to_the_image_before_reclaiming() {
    let conn = open_reclaim_test_db();
    let (sandbox, artifact) = insert_reclaim_sandbox(&conn);
    let tmp = tempfile::tempdir().unwrap();
    let snapshot_dir = tmp.path().join("snapshot");
    write_snapshot_dir_fixture(&snapshot_dir);
    let stream_len = std::fs::metadata(snapshot_dir.join(ROOTFS_BTRFS_SEND_FILENAME))
        .unwrap()
        .len();
    let mut payload = reclaim_payload(&sandbox, &artifact, snapshot_dir.clone());
    payload.meta.rootfs_send_source_id = Some(uuid::Uuid::now_v7());
    let vm = crate::snapshot_upload::vm_artifacts_for_format(SuspendSnapshotFormat::BtrfsSend);
    let local =
        crate::snapshot_upload::write_snapshot_metadata(&payload.meta, &snapshot_dir, &vm, None)
            .unwrap();
    assert!(local.size_bytes >= stream_len);
    assert_eq!(local.rootfs_size_bytes, Some(stream_len));

    let sidecar = || -> SnapshotMeta {
        serde_json::from_slice(
            &std::fs::read(snapshot_dir.join(crate::snapshot_upload::SNAPSHOT_METADATA_FILENAME))
                .unwrap(),
        )
        .unwrap()
    };

    stamp_backup_completed_and_reclaim_stream(&conn, &payload, "backup-1", None).unwrap();
    assert!(backed_up(&conn, &artifact, &sandbox), "marker stamped");
    assert!(snapshot_dir.join(ROOTFS_BTRFS_SEND_FILENAME).exists());

    // An earlier reclaim rewrote the sidecar and was interrupted before it
    // unlinked the stream.
    rewrite_sidecar_for_reclaim(&snapshot_dir, 5000).unwrap();
    let image_counting = sidecar().size_bytes;
    assert_eq!(image_counting, local.size_bytes - stream_len + 5000);

    stamp_backup_completed_and_reclaim_stream(&conn, &payload, "backup-1", Some(5000)).unwrap();
    assert!(!snapshot_dir.join(ROOTFS_BTRFS_SEND_FILENAME).exists());
    let rewritten = sidecar();
    assert_eq!(
        rewritten.rootfs_size_bytes, None,
        "the retained image is not a published send payload"
    );
    assert_eq!(
        rewritten.size_bytes, image_counting,
        "repeating the rewrite must not count the image twice"
    );
    assert_eq!(
        rewritten.rootfs_send_source_id,
        payload.meta.rootfs_send_source_id
    );
    // After the unlink the rewrite is a no-op as well.
    rewrite_sidecar_for_reclaim(&snapshot_dir, 5000).unwrap();
    assert_eq!(sidecar().size_bytes, image_counting);
}

#[test]
fn ready_backup_returns_before_the_retained_source_is_inspected() {
    struct GatedInspector {
        gate: std::sync::Arc<tokio::sync::Notify>,
    }

    #[async_trait::async_trait]
    impl crate::retained_source::RetainedSourceInspector for GatedInspector {
        async fn inspect(
            &self,
            _source: &crate::retained_source::RetainedSource,
            _lane: crate::retained_source::InspectionLane,
        ) -> crate::retained_source::RetainedSourceCheck {
            self.gate.notified().await;
            crate::retained_source::RetainedSourceCheck::Present { rootfs_bytes: 5000 }
        }
    }

    let conn = open_reclaim_test_db();
    let (sandbox, artifact) = insert_reclaim_sandbox(&conn);
    let tmp = tempfile::tempdir().unwrap();
    let snapshot_dir = tmp.path().join("snapshot");
    write_snapshot_dir_fixture(&snapshot_dir);
    let stream = snapshot_dir.join(ROOTFS_BTRFS_SEND_FILENAME);
    let mut payload = reclaim_payload(&sandbox, &artifact, snapshot_dir.clone());
    payload.meta.rootfs_send_source_id = Some(uuid::Uuid::now_v7());
    let vm = crate::snapshot_upload::vm_artifacts_for_format(SuspendSnapshotFormat::BtrfsSend);
    crate::snapshot_upload::write_snapshot_metadata(&payload.meta, &snapshot_dir, &vm, None)
        .unwrap();
    let db = crate::db::SharedConnection::new(conn);
    let gate = std::sync::Arc::new(tokio::sync::Notify::new());
    let executor = SnapshotUploadExecutor {
        db: db.clone(),
        drain_state: std::sync::Arc::new(crate::service::drain::DrainState::default()),
        node_manager: crate::node_manager_transport::fake::unbound_in_absent_dir(),
        volume_manager_socket: absent_volume_manager_socket(),
        retained_source_inspector: std::sync::Arc::new(GatedInspector {
            gate: std::sync::Arc::clone(&gate),
        }),
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        // READY completes without awaiting node-manager: the inspection a
        // reclaim needs belongs to bookkeeping, after the job's outcome.
        assert_eq!(executor.complete_ready_backup(&payload, 42), 42);
        // The marker is stamped by a blocking task that waits on nothing but
        // the database; the stream waits for the gated inspection.
        let deadline = Instant::now() + Duration::from_secs(10);
        while !backed_up(&db.lock().unwrap(), &artifact, &sandbox) && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            backed_up(&db.lock().unwrap(), &artifact, &sandbox),
            "the durability marker never waits for the inspection"
        );
        assert!(stream.exists(), "an unanswered inspection keeps the stream");
        gate.notify_one();
        let deadline = Instant::now() + Duration::from_secs(10);
        while stream.exists() && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(!stream.exists(), "the verified image lets reclaim proceed");
        assert!(backed_up(&db.lock().unwrap(), &artifact, &sandbox));
    });
    drop(runtime);
}

/// The capture host CPU recorded in the artifact's metadata is what the cluster
/// API persists for restore placement, so the Begin request must carry it
/// verbatim, and carry nothing when the capture host was unknown.
#[test]
fn begin_request_carries_the_recorded_capture_host_cpu() {
    use pplx_space_cpu_arch::Arch;
    use pplx_space_execution_spec::{ExecutionMetadata, HostCpu, SnapshotExecutionMetadata};
    use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin};

    let execution = SnapshotExecutionMetadata::new(ExecutionMetadata::initial_firecracker(
        Arch::X86_64,
        vec![],
    ))
    .unwrap();
    for host_cpu in [None, Some("genuineintel-6-85-7")] {
        let execution = execution
            .clone()
            .with_host_cpu(host_cpu.map(|value| HostCpu::parse(value).unwrap()));
        let request = begin_artifact_backup_request(&BeginArtifactBackup {
            sandbox_id: "01939e3e-eeee-7000-8000-000000000030",
            local_artifact_id: "01939e3e-eeee-7000-8000-000000000031",
            artifact_kind: ArtifactKind::Full,
            artifact_origin: ArtifactOrigin::Suspend,
            snapshot_name: None,
            backup_attempt_id: "01939e3e-eeee-7000-8000-000000000032",
            storage_uri: "s3://space-test/suspend-snapshots/attempt?region=us-east-1",
            execution: &execution,
            execution_generation: None,
            execution_generation_names_capture: false,
            fence_verdict_only: false,
        });
        assert_eq!(request.capture_host_cpu.as_deref(), host_cpu);
    }
}

/// The registration names the empty disk slots the capture recorded, which
/// are part of the snapshot's identity. A capture with none names no count,
/// so its request is the one a release before the count sends.
#[test]
fn begin_request_names_the_empty_disk_slots_of_the_capture() {
    use pplx_space_cpu_arch::Arch;
    use pplx_space_execution_spec::{EmptyDiskSlots, ExecutionMetadata, SnapshotExecutionMetadata};
    use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin};

    let execution = SnapshotExecutionMetadata::new(ExecutionMetadata::initial_firecracker(
        Arch::X86_64,
        vec![],
    ))
    .unwrap();
    let most = EmptyDiskSlots::MAX;
    for (count, sent) in [(0, None), (3, Some(3)), (most, Some(u32::from(most)))] {
        let execution = execution
            .clone()
            .with_empty_disk_slots(EmptyDiskSlots::new(count).unwrap());
        let request = begin_artifact_backup_request(&BeginArtifactBackup {
            sandbox_id: "01939e3e-eeee-7000-8000-000000000060",
            local_artifact_id: "01939e3e-eeee-7000-8000-000000000061",
            artifact_kind: ArtifactKind::Full,
            artifact_origin: ArtifactOrigin::Suspend,
            snapshot_name: None,
            backup_attempt_id: "01939e3e-eeee-7000-8000-000000000062",
            storage_uri: "s3://space-test/suspend-snapshots/attempt?region=us-east-1",
            execution: &execution,
            execution_generation: None,
            execution_generation_names_capture: false,
            fence_verdict_only: false,
        });
        assert_eq!(request.empty_disk_slots, sent, "{count}");
    }
}

/// A persisted upload's mark that its execution generation is the capture's
/// own reaches the registration, so cluster-api records the generation only
/// for a marked capture.
#[test]
fn begin_request_carries_the_capture_generation_mark() {
    use pplx_space_cpu_arch::Arch;
    use pplx_space_execution_spec::{ExecutionMetadata, SnapshotExecutionMetadata};
    use pplx_space_sandbox_model::ExecutionGeneration;

    let artifact_id = "01939e3e-eeee-7000-8000-000000000051";
    for names_capture in [false, true] {
        let mut payload =
            reclaim_fixture_payload(artifact_id, std::path::PathBuf::from("/space/cache/s"));
        payload.meta.execution = Some(
            SnapshotExecutionMetadata::new(ExecutionMetadata::initial_firecracker(
                Arch::X86_64,
                vec![],
            ))
            .unwrap(),
        );
        payload.execution_generation = Some(ExecutionGeneration::new(7).unwrap());
        payload.execution_generation_names_capture = names_capture;

        let request =
            begin_artifact_backup_request(&prepared_begin(&payload, artifact_id, false).unwrap());
        assert_eq!(request.execution_generation, Some(7));
        assert_eq!(request.execution_generation_names_capture, names_capture);
    }
}

/// The teardown probe asks for the fence's verdict without registering, and
/// only a reply that doesn't echo the request, from a server that predates
/// verdict-only requests, left a row for the probe to close.
#[test]
fn verdict_only_begin_is_requested_and_its_echo_read() {
    use pplx_space_cpu_arch::Arch;
    use pplx_space_execution_spec::{ExecutionMetadata, SnapshotExecutionMetadata};
    use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin};

    let execution = SnapshotExecutionMetadata::new(ExecutionMetadata::initial_firecracker(
        Arch::X86_64,
        vec![],
    ))
    .unwrap();
    for fence_verdict_only in [false, true] {
        let request = begin_artifact_backup_request(&BeginArtifactBackup {
            sandbox_id: "01939e3e-eeee-7000-8000-000000000040",
            local_artifact_id: "01939e3e-eeee-7000-8000-000000000041",
            artifact_kind: ArtifactKind::Full,
            artifact_origin: ArtifactOrigin::Suspend,
            snapshot_name: None,
            backup_attempt_id: "01939e3e-eeee-7000-8000-000000000042",
            storage_uri: "s3://space-test/suspend-snapshots/attempt?region=us-east-1",
            execution: &execution,
            execution_generation: None,
            execution_generation_names_capture: false,
            fence_verdict_only,
        });
        assert_eq!(request.fence_verdict_only, fence_verdict_only);
    }
    let reply =
        |fence_verdict_only| pplx_space_node_api_client::proto::BeginArtifactBackupResponse {
            fence_verdict_only,
            ..Default::default()
        };
    assert!(!verdict_only_reply_registered(&reply(true)));
    assert!(verdict_only_reply_registered(&reply(false)));
}

/// A volume-manager socket in a fresh directory that nothing creates.
fn absent_volume_manager_socket() -> std::path::PathBuf {
    std::env::temp_dir()
        .join(format!("space-sbx-mgr-test-{}", uuid::Uuid::now_v7()))
        .join("absent-volume-manager.sock")
}

/// A suspend capture's ready backup reports the suspend uncommitted exactly
/// when the node may still hold the runtime that capture was meant to release:
/// in a state that holds one outside a suspend, or suspending or suspended
/// without this capture pinned. A quarantined row counts as one that may hold
/// a runtime. A capture of any other origin, a missing row, and the cleanup
/// states keep the projection.
#[test]
fn suspend_uncommitted_follows_the_row_state_and_its_pin() {
    use crate::state::{SandboxState, SandboxStatus};
    use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin};

    use crate::db::test_fixtures::state_write_fixtures::{
        apply_edge, insert_row, insert_suspended_with_artifact, snapshot_path,
    };

    /// How a case's row reaches its state, and whether its own capture is the
    /// one it pins.
    #[derive(Clone, Copy, Debug)]
    enum Seed {
        /// Rolled back to `paused`, which restores the previous pin.
        PausedPinningAnother,
        /// Resumed from that rollback with this capture pinned.
        StartedPinningCapture,
        Inserted(SandboxStatus),
        /// A node-local suspend before its cleanup completes, or one begun
        /// after a rollback: neither has pinned this capture.
        NodeLocalSuspending,
        /// A teardown suspend that staged another capture.
        TeardownStagedAnother,
        /// A teardown suspend that staged this capture.
        TeardownStagedCapture,
        SuspendedPinningCapture,
        /// A later suspend committed another capture.
        SuspendedPinningAnother,
        /// A suspend whose cleanup pinned another capture.
        CleanupPinningAnother,
    }

    /// Paused `id`, pinning `artifact` as a rolled-back published suspend does.
    fn roll_back_to_paused(conn: &crate::db::Connection, artifact: LocalArtifactId) -> String {
        let id = insert_row(conn, SandboxState::Paused);
        if !crate::db::begin_suspend(conn, &id, artifact).unwrap() {
            panic!("{id} did not begin suspending");
        }
        let expected = crate::db::get_sandbox(conn, &id).unwrap().unwrap();
        if !crate::db::rollback_published_suspend_to_paused(
            conn,
            &expected,
            artifact,
            &snapshot_path(&id),
        )
        .unwrap()
        {
            panic!("{id} did not roll back to paused");
        }
        id
    }

    /// The case's sandbox and the capture its upload names.
    fn seed(conn: &crate::db::Connection, seed: Seed) -> (String, LocalArtifactId) {
        let capture = LocalArtifactId::new();
        let teardown = |conn| {
            let id = pplx_space_sandbox_model::SandboxId::new();
            let staged =
                crate::service::tests::service_tests::insert_stranded_teardown_suspend_sandbox(
                    conn,
                    id,
                    pplx_space_sandbox_model::ExecutionGeneration::new(7).unwrap(),
                );
            (id.to_string(), staged)
        };
        match seed {
            Seed::PausedPinningAnother => {
                (roll_back_to_paused(conn, LocalArtifactId::new()), capture)
            }
            Seed::StartedPinningCapture => {
                let id = roll_back_to_paused(conn, capture);
                apply_edge(conn, &id, &crate::db::edges::RESUME_BEGIN);
                apply_edge(conn, &id, &crate::db::edges::RESUME_COMPLETE);
                (id, capture)
            }
            Seed::Inserted(status) => (insert_row(conn, status), capture),
            Seed::NodeLocalSuspending => {
                let id = insert_row(conn, SandboxState::Paused);
                if !crate::db::begin_suspend(conn, &id, LocalArtifactId::new()).unwrap() {
                    panic!("{id} did not begin suspending");
                }
                (id, capture)
            }
            Seed::TeardownStagedAnother => (teardown(conn).0, capture),
            Seed::TeardownStagedCapture => teardown(conn),
            Seed::SuspendedPinningCapture => insert_suspended_with_artifact(conn),
            Seed::SuspendedPinningAnother => (insert_suspended_with_artifact(conn).0, capture),
            Seed::CleanupPinningAnother => {
                let id = insert_row(conn, SandboxState::Paused);
                if !crate::db::begin_suspend(conn, &id, LocalArtifactId::new()).unwrap() {
                    panic!("{id} did not begin suspending");
                }
                crate::db::pin_suspended_artifact_for_cleanup(
                    conn,
                    &id,
                    LocalArtifactId::new(),
                    &snapshot_path(&id),
                )
                .unwrap();
                (id, capture)
            }
        }
    }

    let cases = [
        (Seed::PausedPinningAnother, true),
        (Seed::StartedPinningCapture, true),
        (Seed::Inserted(SandboxState::Restoring.into()), true),
        (Seed::NodeLocalSuspending, true),
        (Seed::TeardownStagedAnother, true),
        (Seed::TeardownStagedCapture, false),
        (Seed::SuspendedPinningCapture, false),
        (Seed::SuspendedPinningAnother, true),
        (Seed::CleanupPinningAnother, false),
        (Seed::Inserted(SandboxStatus::CLEANUP_FAILED), false),
        (Seed::Inserted(SandboxState::Quarantined.into()), true),
        (Seed::Inserted(SandboxState::Stopped.into()), false),
    ];
    let conn = crate::db::test_conn();
    let seeded: Vec<_> = cases.iter().map(|(case, _)| seed(&conn, *case)).collect();
    let db = crate::db::SharedConnection::new(conn);
    let meta = |sandbox_id: &str, capture, origin: ArtifactOrigin| SnapshotMeta {
        sandbox_id: sandbox_id.to_owned(),
        ..reclaim_fixture_meta(None, Some(ArtifactKind::Full), Some(origin), Some(capture))
    };

    let answers: Vec<_> = seeded
        .iter()
        .map(|(id, capture)| {
            suspend_uncommitted(&db, &meta(id, *capture, ArtifactOrigin::Suspend)).unwrap()
        })
        .collect();
    let expected: Vec<_> = cases.iter().map(|(_, expected)| *expected).collect();
    assert_eq!(answers, expected, "{cases:?}");

    let (first, capture) = &seeded[0];
    assert!(
        !suspend_uncommitted(&db, &meta("sbx-absent", *capture, ArtifactOrigin::Suspend)).unwrap()
    );
    assert!(!suspend_uncommitted(&db, &meta(first, *capture, ArtifactOrigin::Stop)).unwrap());
}
