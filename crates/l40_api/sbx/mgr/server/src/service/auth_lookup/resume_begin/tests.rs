//! A Resume without an activation policy whose node-local SQLite
//! `sandboxes.state` row leaves `paused` while the resume is in its pre-wake
//! policy gate, or is deleted then.
//!
//! The row is a warm-pool member, so the gate has no net-gateway to confirm
//! and returns at once; a test barrier then holds the resume before its
//! `resuming` write while the test moves the row. Node-manager is a fake that
//! answers only `ResumeSandbox`, with the error a VM that is gone gets.
//!
//! The same row and fake show that a resume is admitted, without waiting for
//! activation limiter capacity, before node-manager is asked to resume the VM.
//!
//! The same row and fake, also answering `GetVmState` from a script, show how
//! a resume settles the row when a node mutation fails: the resume itself, or
//! the rollback pause after guest setup fails.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pplx_space_accounts::SandboxOwner;
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_node_mgr_client::proto::{
    GetVmStateRequest, GetVmStateResponse, PauseSandboxRequest, PauseSandboxResponse,
    ResumeSandboxRequest, ResumeSandboxResponse, VmState as WireVmState,
};
use pplx_space_sandbox_model::{
    ExecutionGeneration, RouteGeneration, SandboxId, SandboxRuntimeLabel, SpaceApiRouteIdentity,
};
use tonic::{Code, Status};

use super::BEGIN_BARRIER;
use crate::db::test_fixtures::state_write_fixtures::snapshot;
use crate::node_manager_transport::fake::{FakeNodeManager, ServedNodeManager};
use crate::proto::ResumeRequest;
use crate::service::activation_support::internal_request;
use crate::service::cleanup_executor::TestAdmissionBarrier;
use crate::service::start_support::{
    ActivationAdmissionConfig, ActivationAdmissionKind, ActivationAdmissionLimiter,
    LimitedActivationKind, REQUESTED_VM_ACTIVATIONS,
};
use crate::service::{SandboxManagerService, SandboxManagerServiceOptions};
use crate::state::{SandboxState, SandboxStatus};

const WAIT: Duration = Duration::from_secs(30);

/// What the resume's write finds.
#[derive(Clone, Copy, Debug)]
enum Found {
    State(SandboxStatus),
    /// The row was deleted.
    Missing,
}

/// What the resume answers.
#[derive(Debug)]
enum Expected {
    /// The write applies, and the resume asks node-manager to thaw the VM.
    Resumes,
    /// `Aborted` with this message, every row unchanged and no node-manager
    /// call.
    Aborted(String),
}

/// Wildcard-free, so a new lifecycle state does not compile until it is
/// placed.
fn expected(found: Found) -> Expected {
    let not_applied = |detail: &str| {
        Expected::Aborted(format!(
            "begin resident resume: sandbox state write was not applied: {detail}"
        ))
    };
    let state = match found {
        // The message a resume reported before it had a from-set.
        Found::Missing => return not_applied("missing"),
        Found::State(state) => state,
    };
    // The generic guards refuse a row a cleanup owns before the from-set is
    // consulted, as they do a stop or a delete.
    if state.is_cleanup_owned() {
        return not_applied("superseded_by_cleanup_episode");
    }
    match state.lifecycle() {
        SandboxState::Paused => Expected::Resumes,
        // The generic guards refuse these before the from-set is consulted,
        // with the messages a resume reported before it had a from-set.
        SandboxState::Stopping | SandboxState::Deleting => {
            not_applied("superseded_by_cleanup_episode")
        }
        SandboxState::Quarantined => not_applied("blocked_by_quarantine"),
        // The generic guards admit these; only the from-set refuses them.
        SandboxState::Creating
        | SandboxState::Created
        | SandboxState::Starting
        | SandboxState::Started
        | SandboxState::Stopped
        | SandboxState::Pausing
        | SandboxState::Resuming
        | SandboxState::Checkpointing
        | SandboxState::Suspending
        | SandboxState::Suspended
        | SandboxState::Restoring
        | SandboxState::Failed => Expected::Aborted(format!(
            "begin resident resume: sandbox state write was superseded: sandbox is {state}"
        )),
    }
}

/// A paused warm-pool member whose runtime columns are populated: the test
/// process's pid, route generation 3 and execution generation 7. Nothing in
/// the resume path probes them before its write.
fn insert_paused_pool_member(conn: &crate::db::Connection, sandbox_id: SandboxId, scratch: &str) {
    let id = sandbox_id.to_string();
    crate::db::insert_sandbox(
        conn,
        crate::db::InsertSandboxParams {
            guest_image: Default::default(),
            id: &id,
            uuid8: &SandboxRuntimeLabel::from_sandbox_id(sandbox_id),
            state: SandboxState::Paused.into(),
            template: "seed",
            template_hash: Some("hash"),
            user: &SandboxOwner::parse("user").unwrap(),
            runtime: "fc",
            snapshots_enabled: false,
            rootfs_size_mb: None,
            disk_io_limits: Default::default(),
            pool_template: Some("seed-pool"),
            volume_encryption: false,
            process_env: &BTreeMap::new(),
            auto_lifecycle: &AutoLifecyclePolicy::disabled(),
            network_policy_override: None,
            network_policy_generation: 0,
            network_policy_authority: crate::db::PolicyAuthority::Cluster,
            auto_lifecycle_authority: crate::db::PolicyAuthority::Cluster,
        },
    )
    .unwrap();
    crate::db::update_runtime_fields(
        conn,
        sandbox_id,
        crate::db::RuntimeFields {
            uid: 10_000,
            slot: 3,
            guest_cid: 33,
            pid: std::process::id(),
            spaced_host_pid: Some(10_001),
            netgtw_pid: 10_002,
            vsock_uds_path: &format!("{scratch}/v.sock"),
            api_socket_path: &format!("{scratch}/api.sock"),
            spaced_endpoint_proof: None,
            space_api_route_identity: SpaceApiRouteIdentity {
                route_generation: Some(RouteGeneration::new(3).unwrap()),
                execution_generation: Some(ExecutionGeneration::new(7).unwrap()),
                ..SpaceApiRouteIdentity::default()
            },
            route_identity_provenance:
                crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::Unfenced,
        },
    )
    .unwrap();
}

/// Move the paused row to what the write should find. `stopped` is reached by
/// the writers Stop runs, which take neither the wake nor the artifact lock: a
/// non-blocking Stop's admission of the paused VM, then its completion.
/// `quarantined` is reached by its writer too, `failed`, which only releases
/// before the public baseline stored, is written raw, every other state by the
/// store's state writer from `paused`, and `Missing` deletes the row.
fn move_row(conn: &crate::db::Connection, id: &str, found: Found) {
    let state = match found {
        Found::Missing => {
            crate::db::delete_sandbox(conn, id).unwrap();
            assert!(crate::db::get_sandbox(conn, id).unwrap().is_none());
            return;
        }
        Found::State(state) => state,
    };
    match state.unowned() {
        Some(SandboxState::Paused) => {}
        Some(SandboxState::Stopped) => {
            crate::db::test_fixtures::state_write_fixtures::stop(conn, id)
        }
        None => {
            crate::db::test_fixtures::state_write_fixtures::write_status(conn, id, state);
        }
        // Runtime reconciliation's quarantine of a paused row it cannot prove.
        Some(SandboxState::Quarantined) => {
            let quarantined = crate::db::mark_quarantined_from_state(
                conn,
                id,
                SandboxState::Paused,
                pplx_space_sandbox_model::SandboxQuarantineSource::SbxManager,
                pplx_space_sandbox_model::SandboxQuarantineReasonCode::RuntimeProbeInconsistent,
                "runtime contradicts the paused row",
                pplx_space_sandbox_model::SandboxQuarantineNextAction::RequiresOperatorAttention,
            )
            .unwrap();
            if !quarantined {
                panic!("the paused row was not quarantined");
            }
        }
        // A row an older release left `failed`; no current writer stores it.
        Some(SandboxState::Failed) => {
            crate::db::test_fixtures::other_release::failed_lifecycle_clearing_restore_columns(
                conn, id,
            );
        }
        // The store's state writer, from the paused row.
        Some(state) => {
            let outcome = crate::db::update_state_from_states(
                conn,
                id,
                crate::db::StateSet::of(&[SandboxState::Paused]),
                state,
            )
            .unwrap();
            if !matches!(outcome, crate::db::StateWriteOutcome::Applied { .. }) {
                panic!("{state}: {outcome:?}");
            }
        }
    }
    let row = crate::db::get_sandbox(conn, id).unwrap().unwrap();
    assert_eq!(row.state, state, "{state}: the row moved");
}

/// Every case runs before the assertion, so a failure lists each case that
/// answered differently.
#[tokio::test]
async fn policy_free_resume_writes_resuming_only_over_paused() {
    let cases = SandboxStatus::sweep()
        .into_iter()
        .map(Found::State)
        .chain([Found::Missing]);
    let mut mismatches = Vec::new();
    for found in cases {
        let scratch = tempfile::tempdir().unwrap();
        let node_manager = FakeNodeManager::default()
            .unary(
                "ResumeSandbox",
                |_: ResumeSandboxRequest| -> Result<ResumeSandboxResponse, Status> {
                    Err(Status::not_found("no Firecracker process for the sandbox"))
                },
            )
            .serve();
        let conn = crate::db::test_conn();
        let sandbox_id = SandboxId::new();
        let id = sandbox_id.to_string();
        insert_paused_pool_member(&conn, sandbox_id, &scratch.path().to_string_lossy());
        let service = SandboxManagerService::new_with_options(
            conn,
            SandboxManagerServiceOptions {
                node_manager: node_manager.connector(),
                ..SandboxManagerServiceOptions::for_test_in(scratch.path())
            },
        );
        let barrier = Arc::new(TestAdmissionBarrier {
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Semaphore::new(0),
        });
        let resume = tokio::spawn(BEGIN_BARRIER.scope(Arc::clone(&barrier), {
            let service = service.clone();
            let id = id.clone();
            async move {
                service
                    .resume(internal_request(ResumeRequest {
                        sandbox_id: id,
                        ..Default::default()
                    }))
                    .await
                    .map(|_| ())
            }
        }));
        tokio::time::timeout(WAIT, barrier.entered.notified())
            .await
            .expect("the resume reaches its write within 30 seconds");

        let before = {
            let db = service.db_conn().unwrap();
            move_row(&db, &id, found);
            snapshot(&db)
        };
        barrier.release.add_permits(1);
        let result = tokio::time::timeout(WAIT, resume)
            .await
            .expect("the resume finishes within 30 seconds")
            .unwrap()
            .map_err(|status| (status.code(), status.message().to_owned()));
        let calls = node_manager.calls();

        let expected = expected(found);
        let matched = match &expected {
            Expected::Resumes => {
                matches!(result, Err((Code::Internal, _)))
                    && calls.iter().any(|call| call == "ResumeSandbox")
            }
            Expected::Aborted(message) => {
                result == Err((Code::Aborted, message.clone()))
                    && snapshot(&service.db_conn().unwrap()) == before
                    && calls.is_empty()
            }
        };
        if !matched {
            mismatches.push(format!(
                "{found:?}: expected {expected:?}; got {result:?}, node-manager calls \
                 {calls:?}, rows unchanged: {}",
                snapshot(&service.db_conn().unwrap()) == before
            ));
        }
        service.shutdown_token.cancel();
        service.task_tracker.close();
        tokio::time::timeout(WAIT, service.task_tracker.wait())
            .await
            .expect("service tasks stop within 30 seconds of shutdown");
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
}

/// Which public call resumes the paused VM.
#[derive(Clone, Copy, Debug)]
enum ResumeEntry {
    Resume,
    Wake,
}

/// A resident resume, by Resume or by a blocking Wake, passes the VM
/// launch-time admission before it asks node-manager to thaw the VM. While
/// the node is sealed the admission refuses it: node-manager is never asked
/// and the row stays `paused`.
#[rstest::rstest]
#[tokio::test]
async fn resident_resume_is_admitted_before_the_vm_resumes(
    #[values(ResumeEntry::Resume, ResumeEntry::Wake)] entry: ResumeEntry,
    #[values(false, true)] sealed: bool,
) {
    let scratch = tempfile::tempdir().unwrap();
    let admitted = Arc::new(Mutex::new(Vec::new()));
    let admitted_at_resume = Arc::new(Mutex::new(None));
    let in_flight_at_resume = Arc::new(Mutex::new(None));
    let seal_slot = Arc::new(Mutex::new(
        None::<Arc<crate::activation_seal::ActivationSeal>>,
    ));
    let node_manager = FakeNodeManager::default()
        .unary("ResumeSandbox", {
            let admitted = Arc::clone(&admitted);
            let admitted_at_resume = Arc::clone(&admitted_at_resume);
            let in_flight_at_resume = Arc::clone(&in_flight_at_resume);
            let seal_slot = Arc::clone(&seal_slot);
            move |_: ResumeSandboxRequest| -> Result<ResumeSandboxResponse, Status> {
                *admitted_at_resume.lock().unwrap() = Some(admitted.lock().unwrap().clone());
                let seal = seal_slot.lock().unwrap().clone().unwrap();
                *in_flight_at_resume.lock().unwrap() = Some(seal.status().in_flight);
                Err(Status::not_found("no Firecracker process for the sandbox"))
            }
        })
        .serve();
    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new();
    insert_paused_pool_member(&conn, sandbox_id, &scratch.path().to_string_lossy());
    let mut service = SandboxManagerService::new_with_options(
        conn,
        SandboxManagerServiceOptions {
            node_manager: node_manager.connector(),
            ..SandboxManagerServiceOptions::for_test_in(scratch.path())
        },
    );
    // The limiter's only slot is held, so a resume that waited for limiter
    // capacity would not reach node-manager.
    service.activation_admission_limiter = Arc::new(ActivationAdmissionLimiter::with_config(
        ActivationAdmissionConfig {
            max_concurrent_activations: 1,
            refill_rps: 100.0,
            burst: 100.0,
        },
    ));
    let _held = service
        .activation_admission_limiter
        .try_acquire(LimitedActivationKind::Cold)
        .expect("the test holds the limiter's only slot");

    *seal_slot.lock().unwrap() = Some(Arc::clone(&service.activation_seal));
    if sealed {
        service.activation_seal.seal(&service.db, 5).unwrap();
    }
    let resume = async {
        match entry {
            ResumeEntry::Resume => service
                .resume(internal_request(ResumeRequest {
                    sandbox_id: sandbox_id.to_string(),
                    ..Default::default()
                }))
                .await
                .map(drop),
            ResumeEntry::Wake => service
                .wake(internal_request(crate::proto::WakeRequest {
                    sandbox_id: sandbox_id.to_string(),
                    blocking: true,
                    ..Default::default()
                }))
                .await
                .map(drop),
        }
    };
    let result = tokio::time::timeout(
        WAIT,
        REQUESTED_VM_ACTIVATIONS.scope(Arc::clone(&admitted), resume),
    )
    .await
    .expect("the resume finishes within 30 seconds");

    if sealed {
        let refused = result.expect_err("a sealed node refuses the resume");
        assert_eq!(refused.code(), Code::FailedPrecondition, "{refused:?}");
        assert!(
            refused
                .message()
                .contains(crate::activation_seal::ACTIVATIONS_SEALED_MARKER),
            "{refused:?}"
        );
        assert_eq!(*admitted_at_resume.lock().unwrap(), None);
        assert_eq!(
            service
                .lookup_sandbox(&sandbox_id.to_string())
                .unwrap()
                .state,
            SandboxStatus::from(SandboxState::Paused)
        );
    } else {
        assert_eq!(
            result.map_err(|status| status.code()),
            Err(Code::Internal),
            "the fake answers ResumeSandbox with the error a VM that is gone gets"
        );
        assert_eq!(
            *admitted_at_resume.lock().unwrap(),
            Some(vec![ActivationAdmissionKind::ResidentResume]),
            "node-manager was asked to resume the VM only after it requested admission"
        );
        assert_eq!(
            *in_flight_at_resume.lock().unwrap(),
            Some(vec![sandbox_id.to_string()]),
            "the resume is in flight while it thaws the VM"
        );
    }
    service.activation_seal.assert_quiesced();
    assert_eq!(
        *admitted.lock().unwrap(),
        vec![ActivationAdmissionKind::ResidentResume]
    );
    service.shutdown_token.cancel();
    service.task_tracker.close();
    tokio::time::timeout(WAIT, service.task_tracker.wait())
        .await
        .expect("service tasks stop within 30 seconds of shutdown");
}

/// A `GetVmState` handler that answers each call with the next scripted read,
/// `None` as an unavailable node-manager, and fails every call past the end.
fn scripted_vm_state(
    reads: &[Option<WireVmState>],
) -> impl Fn(GetVmStateRequest) -> Result<GetVmStateResponse, Status> + Send + Sync + 'static {
    let reads = Mutex::new(
        reads
            .iter()
            .copied()
            .collect::<std::collections::VecDeque<_>>(),
    );
    move |_| match reads.lock().unwrap().pop_front().flatten() {
        Some(state) => Ok(GetVmStateResponse {
            state: state as i32,
        }),
        None => Err(Status::unavailable("test VM state unavailable")),
    }
}

/// How a failed resident resume left the row.
#[derive(Debug, PartialEq)]
enum Settled {
    /// Restored to `paused`, with no failure reason.
    Paused,
    /// Quarantined as a failed resident resume.
    Quarantined,
    /// Left `resuming` for resident recovery, with no failure reason.
    Resuming,
    /// Recovered to `started`, with no failure reason.
    Started,
}

/// A service over one paused pool member that resumes against `node_manager`.
struct ResumedMember {
    service: SandboxManagerService,
    id: String,
    _scratch: tempfile::TempDir,
}

impl ResumedMember {
    /// Resume the paused pool member against `node_manager` with a one-second
    /// ready timeout, and return the caller's result.
    async fn resume(node_manager: &ServedNodeManager) -> (Self, Result<(), Status>) {
        let scratch = tempfile::tempdir().unwrap();
        let conn = crate::db::test_conn();
        let sandbox_id = SandboxId::new();
        let id = sandbox_id.to_string();
        insert_paused_pool_member(&conn, sandbox_id, &scratch.path().to_string_lossy());
        let service = SandboxManagerService::new_with_options(
            conn,
            SandboxManagerServiceOptions {
                node_manager: node_manager.connector(),
                ..SandboxManagerServiceOptions::for_test_in(scratch.path())
            },
        );
        // A resume may wait out node-manager's whole claim wait.
        let result = tokio::time::timeout(
            WAIT + pplx_space_node_mgr_client::SANDBOX_CLAIM_WAIT_LIMIT,
            service.resume(internal_request(ResumeRequest {
                sandbox_id: id.clone(),
                ready_timeout_secs: Some(1),
                ..Default::default()
            })),
        )
        .await
        .expect("the resume finishes within its bound")
        .map(drop);
        let member = Self {
            service,
            id,
            _scratch: scratch,
        };
        (member, result)
    }

    fn row(&self) -> crate::db::SandboxRow {
        self.service.lookup_sandbox(&self.id).unwrap()
    }

    fn settled(&self) -> Settled {
        let db = self.service.db_conn().unwrap();
        let row = crate::db::get_sandbox(&db, &self.id).unwrap().unwrap();
        let reason = crate::db::current_quarantine_reason_wire_value(&db, &self.id).unwrap();
        if row.state == SandboxStatus::from(SandboxState::Quarantined) {
            assert_eq!(
                reason.as_deref(),
                Some(
                    pplx_space_sandbox_model::SandboxQuarantineReasonCode::ResidentResumeFailed
                        .as_str()
                )
            );
            return Settled::Quarantined;
        }
        assert_eq!(row.failure_reason, None);
        assert_eq!(reason, None);
        match row.state.unowned() {
            Some(SandboxState::Paused) => Settled::Paused,
            Some(SandboxState::Resuming) => Settled::Resuming,
            Some(SandboxState::Started) => Settled::Started,
            _ => panic!("unexpected settlement: {}", row.state),
        }
    }

    async fn shut_down(self) {
        self.service.shutdown_token.cancel();
        self.service.task_tracker.close();
        tokio::time::timeout(WAIT, self.service.task_tracker.wait())
            .await
            .expect("service tasks stop within 30 seconds of shutdown");
    }
}

/// Resume the paused pool member against `node_manager` with a one-second
/// ready timeout, and return the caller's result and how the row settled.
async fn resume_and_settle(node_manager: &ServedNodeManager) -> (Result<(), Status>, Settled) {
    let (member, result) = ResumedMember::resume(node_manager).await;
    let settled = member.settled();
    member.shut_down().await;
    (result, settled)
}

fn vm_state_reads(node_manager: &ServedNodeManager) -> usize {
    node_manager
        .calls()
        .iter()
        .filter(|call| *call == "GetVmState")
        .count()
}

/// A failed `ResumeSandbox` settles the row from the runtime state. A first
/// read that fails is read again until two reads agree only when the resume
/// failed `Unavailable` with no client transport failure in its source, as
/// node-manager answers before issuing this request's runtime call; this
/// request then started no change, though other work on the sandbox may.
/// Any other failure keeps the single read: a `FailedPrecondition` fence
/// refusal, since `GetVmState` does not check the execution the resume was
/// fenced to, a `DeadlineExceeded` resume, which can still land after later
/// reads and so stays `resuming` unless the read shows it ran or the VM is
/// gone, and a refused-before-start mark on any code but `Unavailable`.
#[tokio::test]
async fn failed_resident_resume_settles_from_the_runtime_state() {
    use WireVmState::{NotStarted, Paused, Running, Shutdown};
    let unavailable = || Status::unavailable("test resume failed");
    let refused = || Status::failed_precondition("test resume failed");
    let timed_out = || Status::deadline_exceeded("test resume failed");
    let cancelled = || Status::cancelled("test resume failed");
    // The mark is not reserved to `Unavailable`: the shared transport
    // admission marks a `ResourceExhausted`. Only a marked `Unavailable`
    // skips the observation.
    let marked_exhausted = || {
        pplx_space_common_grpc::refused_before_start(
            Status::resource_exhausted("test resume failed"),
            Duration::from_secs(1),
        )
    };
    for (resume_error, reads, expected, expected_reads) in [
        // A failed first read beside a transient resume failure.
        (
            unavailable(),
            &[None, Some(Paused), Some(Paused)][..],
            Settled::Paused,
            3,
        ),
        (
            unavailable(),
            &[None, None, None, None][..],
            Settled::Quarantined,
            4,
        ),
        // No two consecutive equal resident reads.
        (
            unavailable(),
            &[None, Some(Running), Some(Paused), Some(Running)][..],
            Settled::Quarantined,
            4,
        ),
        // A fence refusal keeps the single read.
        (
            refused(),
            &[None, Some(Paused), Some(Paused)][..],
            Settled::Quarantined,
            1,
        ),
        // A timed-out resume can still thaw the VM after later reads, so a
        // paused or unreadable VM leaves the row to resident recovery.
        (
            timed_out(),
            &[None, Some(Paused), Some(Paused)][..],
            Settled::Resuming,
            1,
        ),
        (timed_out(), &[Some(Paused)][..], Settled::Resuming, 1),
        (cancelled(), &[None][..], Settled::Resuming, 1),
        // A VM that is gone is affirmative evidence, whatever the failure.
        (
            timed_out(),
            &[Some(NotStarted)][..],
            Settled::Quarantined,
            1,
        ),
        (timed_out(), &[Some(Shutdown)][..], Settled::Quarantined, 1),
        // A first read that answers is used as it is.
        (unavailable(), &[Some(Paused)][..], Settled::Paused, 1),
        (
            marked_exhausted(),
            &[None, Some(Paused), Some(Paused)][..],
            Settled::Quarantined,
            1,
        ),
    ] {
        let case = format!("{:?} {reads:?}", resume_error.code());
        let node_manager = FakeNodeManager::default()
            .unary(
                "ResumeSandbox",
                move |_: ResumeSandboxRequest| -> Result<ResumeSandboxResponse, Status> {
                    Err(resume_error.clone())
                },
            )
            .unary("GetVmState", scripted_vm_state(reads))
            .serve();

        let (result, settled) = resume_and_settle(&node_manager).await;

        let error = result.expect_err(&case);
        assert!(
            error.message().starts_with("resume failed:"),
            "{case}: {error:?}"
        );
        assert_eq!(settled, expected, "{case}: {error:?}");
        if settled == Settled::Resuming {
            assert_eq!(error.code(), Code::Unavailable, "{case}: {error:?}");
        }
        assert_eq!(vm_state_reads(&node_manager), expected_reads, "{case}");
    }
}

/// Node-manager gave up on a resume that Firecracker had not answered within
/// its deadline, and the VM state was unreadable too: the resume may still
/// thaw the VM. The caller gets a retryable error and the row stays
/// `resuming`; once the runtime answers `running`, resident recovery settles
/// it `started` instead of the sandbox staying quarantined.
#[tokio::test(start_paused = true)]
async fn timed_out_resume_with_unreadable_state_recovers_to_started() {
    use WireVmState::Running;
    let node_manager = FakeNodeManager::default()
        .unary("ResumeSandbox", |_: ResumeSandboxRequest| {
            Err::<ResumeSandboxResponse, _>(Status::deadline_exceeded(
                "Firecracker did not resume the VM within 10s",
            ))
        })
        .unary(
            "GetVmState",
            scripted_vm_state(&[None, Some(Running), Some(Running)]),
        )
        .serve();

    let (member, result) = ResumedMember::resume(&node_manager).await;

    let error = result.expect_err("an unconfirmed resume fails");
    assert_eq!(member.settled(), Settled::Resuming, "{error:?}");
    assert_eq!(error.code(), Code::Unavailable, "{error:?}");
    let service = &member.service;
    // Until recovery settles the row, a second resume or a blocking wake is
    // refused at once and retryably, and neither keeps the wake lock that
    // recovery needs.
    let retried = tokio::time::timeout(Duration::from_secs(5), async {
        let resume = service
            .resume(internal_request(ResumeRequest {
                sandbox_id: member.id.clone(),
                ..Default::default()
            }))
            .await
            .map(drop);
        let wake = service
            .wake(internal_request(crate::proto::WakeRequest {
                sandbox_id: member.id.clone(),
                blocking: true,
                ..Default::default()
            }))
            .await
            .map(drop);
        (resume, wake)
    })
    .await
    .expect("callers are answered without waiting for recovery");
    for retried in [retried.0, retried.1] {
        assert_eq!(
            retried.map_err(|status| status.code()),
            Err(Code::Unavailable)
        );
    }
    assert_eq!(member.settled(), Settled::Resuming);
    let record = service
        .recover_resident_with_probe(
            member.row(),
            std::path::Path::new(pplx_space_host_layout::paths::SANDBOX_RUN_DIR),
            |id| async move {
                crate::runtime_reconciliation::observe_vm_state(
                    &id,
                    "test resident recovery",
                    &service.node_manager,
                )
                .await
            },
            |_| async { Ok(()) },
        )
        .await
        .unwrap();
    assert_eq!(
        record.outcome,
        crate::db::StartupRecoveryOutcome::State(SandboxState::Started)
    );
    assert_eq!(member.settled(), Settled::Started);
    member.shut_down().await;
}

/// Node-manager refused the resume before any of its work started, after its
/// wait for the sandbox's claim ran out. The VM is as the resume found it, so
/// the row returns to `paused` without a state read, even with a host too
/// slow to answer one, and the caller gets the refusal, still marked and with
/// its retry hint. The refusal comes only once node-manager's claim wait has
/// run out, and the resume must not give up before it does.
#[tokio::test(start_paused = true)]
async fn resume_refused_before_start_returns_to_paused_without_a_state_read() {
    const HINT: Duration = Duration::from_secs(1);
    let node_manager = FakeNodeManager::default()
        .unary_async("ResumeSandbox", |_: ResumeSandboxRequest| async {
            tokio::time::sleep(pplx_space_node_mgr_client::SANDBOX_CLAIM_WAIT_LIMIT).await;
            Err::<ResumeSandboxResponse, _>(pplx_space_common_grpc::refused_before_start(
                Status::unavailable("synthetic claim wait ran out"),
                HINT,
            ))
        })
        .unary("GetVmState", |_: GetVmStateRequest| {
            Err::<GetVmStateResponse, _>(Status::deadline_exceeded("synthetic slow host"))
        })
        .serve();

    let (result, settled) = resume_and_settle(&node_manager).await;

    let error = result.expect_err("a refused resume fails");
    assert_eq!(settled, Settled::Paused, "{error:?}");
    assert_eq!(vm_state_reads(&node_manager), 0);
    assert_eq!(error.code(), Code::Unavailable, "{error:?}");
    assert!(
        pplx_space_common_grpc::is_refused_before_start(&error),
        "{error:?}"
    );
    assert_eq!(pplx_space_common_grpc::retry_after(&error), Some(HINT));
}

/// Guest setup fails after the VM resumed and the rollback pause is refused
/// `Unavailable`: a failed first read is read again, two paused reads restore
/// `paused`, and two running reads quarantine the row.
#[tokio::test]
async fn failed_rollback_pause_settles_from_the_runtime_state() {
    use WireVmState::{Paused, Running};
    for (reads, expected) in [
        (&[None, Some(Paused), Some(Paused)][..], Settled::Paused),
        (
            &[None, Some(Running), Some(Running)][..],
            Settled::Quarantined,
        ),
    ] {
        let node_manager = FakeNodeManager::default()
            .unary("ResumeSandbox", |_: ResumeSandboxRequest| {
                Ok(ResumeSandboxResponse {})
            })
            .unary("PauseSandbox", |_: PauseSandboxRequest| {
                Err::<PauseSandboxResponse, _>(Status::unavailable("test pause failed"))
            })
            .unary("GetVmState", scripted_vm_state(reads))
            .serve();

        let (result, settled) = resume_and_settle(&node_manager).await;

        let case = format!("{reads:?}");
        let error = result.expect_err(&case);
        assert!(
            error.message().contains("rollback pause failed: "),
            "{case}: {error:?}"
        );
        assert_eq!(settled, expected, "{case}: {error:?}");
        assert_eq!(vm_state_reads(&node_manager), 3, "{case}");
    }
}

/// Only an `Unavailable` with no client transport failure in its source chain
/// is read again. A wire-decoded status has no source; a status the client
/// made from a lost connection keeps the I/O error as its source.
#[test]
fn only_an_unavailable_without_a_transport_failure_is_read_again() {
    use super::super::is_unavailable_without_transport_failure;

    assert!(is_unavailable_without_transport_failure(
        &Status::unavailable("synthetic refusal")
    ));
    let mut transport = Status::unavailable("transport error");
    transport.set_source(Arc::new(std::io::Error::from(
        std::io::ErrorKind::ConnectionReset,
    )));
    assert!(!is_unavailable_without_transport_failure(&transport));
    for code in [Code::DeadlineExceeded, Code::FailedPrecondition] {
        assert!(
            !is_unavailable_without_transport_failure(&Status::new(code, "synthetic failure")),
            "{code:?}"
        );
    }
    // A client transport failure may have reached node-manager, unlike a
    // node-made refusal; a deadline or cancellation leaves the change running.
    use super::super::resident_mutation_outcome_unknown;
    assert!(resident_mutation_outcome_unknown(&transport));
    for (code, unknown) in [
        (Code::DeadlineExceeded, true),
        (Code::Cancelled, true),
        (Code::Unavailable, false),
        (Code::FailedPrecondition, false),
        (Code::Internal, false),
    ] {
        assert_eq!(
            resident_mutation_outcome_unknown(&Status::new(code, "synthetic failure")),
            unknown,
            "{code:?}"
        );
    }
}
