use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use pplx_space_accounts::{NodeId, OrgId};
use pplx_space_public_api::{
    OperationId, OperationKind, OperationState, OperationTargetType, PublicErrorCode,
    PublicSandboxId, PublicVolumeId,
};
use serde_json::json;
use uuid::Uuid;

use super::{
    FileSystemOwner, MakeFileSystemCommand, MountEnd, MountFailure, MountOutcome, MountPathCheck,
    MountRecord, MountReservation, MountReservationKey, MountSlot, MountStateError,
    MountStateFuture, MountStateStore, MountTarget, MountTargetError, NodeAsked, NodeDetail,
    OperationFailure, OperationSuccess, PATH_CHECK_ASKS, ReserveMountError, ReservedMount,
    VOLUME_MOUNT_CHECK_DEADLINE, VOLUME_MOUNT_NODE_DEADLINE, VolumeAccess, VolumeAttachment,
    VolumeFailureReason, VolumeMount, VolumeMountNodeError, VolumeMountNodeRequest,
    VolumeMountOperationExecutor, VolumeState,
    fakes::{
        FakeMountTargets, FakeNodeAnswer, FakeNodeCall, FakeVolumeMountNode,
        InMemoryMountStateStore, MountStateCalls, StoredOperationEnd, failure_under, success_under,
    },
    filesystem_uuid_text,
};
use crate::{
    public_operation_driver::{OperationEnd, OperationExecution, OperationExecutionResult},
    public_operations::{ApiProduct, ClaimedPublicOperation, PublicOperationRequeueReason},
};

/// One organization with one `available` volume, a sandbox on a node, and
/// the executor on the three.
struct Fixture {
    org_id: OrgId,
    volume_id: PublicVolumeId,
    sandbox_id: PublicSandboxId,
    target: MountTarget,
    store: Arc<InMemoryMountStateStore>,
    targets: Arc<FakeMountTargets>,
    node: Arc<FakeVolumeMountNode>,
    executor: VolumeMountOperationExecutor,
}

/// A call to the node, by its kind.
#[derive(Debug, Clone, Copy)]
enum Step {
    Check,
    Format,
    Attach,
}

impl Fixture {
    /// `answer` is what the node answers to a call that attaches and mounts.
    /// It finds the path empty, with `OWNER` as the owner of a new file
    /// system, and makes the file system.
    fn new(answer: FakeNodeAnswer) -> Self {
        let org_id = OrgId::from_uuid(Uuid::now_v7());
        let volume_id = PublicVolumeId::from_uuid(Uuid::now_v7());
        let target = MountTarget {
            node_id: NodeId::from_uuid(Uuid::now_v7()),
        };
        let store = Arc::new(InMemoryMountStateStore::new());
        store.add_volume(org_id, volume_id);
        let targets = Arc::new(FakeMountTargets::new(target));
        let node = Arc::new(FakeVolumeMountNode::new(answer));
        node.set_default_user(OWNER);
        let executor = VolumeMountOperationExecutor::new(
            store.clone(),
            targets.clone(),
            node.clone(),
            VOLUME_MOUNT_NODE_DEADLINE,
        );
        Self {
            org_id,
            volume_id,
            sandbox_id: PublicSandboxId::from_uuid(Uuid::now_v7()),
            target,
            store,
            targets,
            node,
            executor,
        }
    }

    /// The executor of the fixture on another store.
    fn executor_on(&self, store: Arc<dyn MountStateStore>) -> VolumeMountOperationExecutor {
        VolumeMountOperationExecutor::new(
            store,
            self.targets.clone(),
            self.node.clone(),
            VOLUME_MOUNT_NODE_DEADLINE,
        )
    }

    /// A store on the one of the fixture in which `event` happens right
    /// before the write `before` of an attempt.
    fn interrupted(&self, before: Before, event: Event) -> Arc<InterruptedStore> {
        Arc::new(InterruptedStore {
            store: self.store.clone(),
            node: self.node.clone(),
            sandbox_id: self.sandbox_id,
            before,
            event,
            held_after_event: Mutex::new(None),
        })
    }

    /// One attempt of the executor of the fixture; see [`attempt`].
    async fn run(&self, operation: &ClaimedPublicOperation) -> OperationExecutionResult {
        attempt(&self.executor, &self.store, operation).await
    }

    /// What the store and the node hold for the mount of the operation.
    fn held(&self, operation: &ClaimedPublicOperation) -> Held {
        held(&self.store, &self.node, &self.key(operation))
    }

    fn mount(&self) -> VolumeMount {
        mount(self.volume_id, self.sandbox_id, "/data")
    }

    /// Reserve the volume for a new operation and return that operation as
    /// the dispatcher would claim it.
    async fn reserved(&self) -> ClaimedPublicOperation {
        let operation_id = OperationId::from_uuid(Uuid::now_v7());
        self.store
            .reserve(MountReservation {
                org_id: self.org_id,
                operation_id,
                mount: self.mount(),
                slots: SLOTS,
            })
            .await
            .expect("the volume is available");
        claimed(self.org_id, operation_id, &self.mount())
    }

    fn key(&self, operation: &ClaimedPublicOperation) -> MountReservationKey {
        MountReservationKey {
            org_id: self.org_id,
            volume_id: self.volume_id,
            operation_id: operation.id,
        }
    }

    fn state(&self) -> VolumeState {
        self.store
            .state(self.org_id, self.volume_id)
            .expect("the volume exists")
    }

    fn attaching(&self, operation: &ClaimedPublicOperation) -> VolumeState {
        VolumeState::Attaching {
            latest_operation_id: operation.id,
            attachments: vec![self.attachment(operation)],
        }
    }

    fn attachment(&self, operation: &ClaimedPublicOperation) -> VolumeAttachment {
        VolumeAttachment {
            sandbox_id: self.sandbox_id,
            path: "/data".to_owned(),
            subpath: None,
            access: VolumeAccess::Write,
            operation_id: operation.id,
        }
    }

    /// The UUID that the store holds for the file system of the volume.
    fn filesystem_uuid(&self) -> Uuid {
        let (filesystem_uuid, _) = self
            .store
            .file_system(self.org_id, self.volume_id)
            .expect("the volume was given the UUID of a file system");
        filesystem_uuid
    }

    /// The calls of `steps` as the first reservation of the volume sends
    /// them to the node.
    fn calls(&self, operation: &ClaimedPublicOperation, steps: &[Step]) -> Vec<FakeNodeCall> {
        steps
            .iter()
            .map(|step| match step {
                Step::Check => FakeNodeCall::CheckPath(MountPathCheck {
                    org_id: self.org_id,
                    node_id: self.target.node_id,
                    operation_id: operation.id,
                    mount: self.mount(),
                }),
                Step::Format => FakeNodeCall::MakeFileSystem(MakeFileSystemCommand {
                    org_id: self.org_id,
                    node_id: self.target.node_id,
                    operation_id: operation.id,
                    operation_counter: FIRST_RESERVATION.operation_counter,
                    volume_id: self.volume_id,
                    filesystem_uuid: self.filesystem_uuid(),
                    owner: OWNER,
                }),
                Step::Attach => FakeNodeCall::AttachAndMount(VolumeMountNodeRequest {
                    org_id: self.org_id,
                    node_id: self.target.node_id,
                    operation_id: operation.id,
                    mount: self.mount(),
                    reserved: FIRST_RESERVATION,
                    filesystem_uuid: self.filesystem_uuid(),
                }),
            })
            .collect()
    }

    /// Run a reserved mount that does not finish. The operation fails with
    /// `reason` and its text, and `failed_bound` tells whether the volume
    /// stays bound with a reason or is `available` again. A mount that is
    /// cancelled never recorded that the node is asked, and a mount that
    /// stays bound is never cancelled. The call of the store that recorded
    /// the failure ended the operation. A volume that stays bound keeps its
    /// slot and takes no new mount; one that is `available` gave its slot
    /// back.
    async fn fails(
        &self,
        reason: &str,
        message: &str,
        failed_bound: Option<VolumeFailureReason>,
    ) -> ClaimedPublicOperation {
        let operation = self.reserved().await;

        let result = self.run(&operation).await;

        assert_eq!(result.state, OperationState::Failed, "{reason}");
        assert_eq!(
            result.terminal_error_code,
            Some(PublicErrorCode::OperationFailed),
            "{reason}"
        );
        assert_eq!(
            result.terminal_error_json,
            Some(json!({"failure_reason": reason, "message": message}))
        );
        assert_eq!(result.result_json, None, "{reason}");
        assert_eq!(result.retry_after, None, "{reason}");
        assert!(
            matches!(
                self.store.operation_end(operation.id),
                Some(StoredOperationEnd::Failed(_))
            ),
            "{reason}"
        );
        let calls = self.store.calls();
        assert_eq!(calls.confirm, 0, "{reason}");
        match failed_bound {
            Some(failure_reason) => {
                assert_eq!(
                    self.state(),
                    VolumeState::FailedBound {
                        latest_operation_id: operation.id,
                        attachments: vec![self.attachment(&operation)],
                        failure_reason,
                    },
                    "{reason}"
                );
                assert_eq!(
                    (calls.mark_node_asked, calls.fail, calls.cancel),
                    (1, 1, 0),
                    "{reason}"
                );
                assert_eq!(
                    self.store.slot(self.org_id, self.volume_id),
                    Some(FIRST_RESERVATION.slot),
                    "{reason}"
                );
                let failed_bound = self.state();
                assert_eq!(
                    self.store
                        .reserve(MountReservation {
                            org_id: self.org_id,
                            operation_id: OperationId::from_uuid(Uuid::now_v7()),
                            mount: self.mount(),
                            slots: SLOTS,
                        })
                        .await,
                    Err(ReserveMountError::VolumeInUse),
                    "{reason}"
                );
                assert_eq!(self.state(), failed_bound, "{reason}");
            }
            None => {
                assert_eq!(
                    self.state(),
                    VolumeState::Available {
                        latest_operation_id: Some(operation.id),
                    },
                    "{reason}"
                );
                assert_eq!(
                    (calls.mark_node_asked, calls.fail, calls.cancel),
                    (0, 0, 1),
                    "{reason}"
                );
                assert_eq!(
                    self.store.slot(self.org_id, self.volume_id),
                    None,
                    "{reason}"
                );
            }
        }
        operation
    }
}

/// The number of slots that the mounts of these tests choose from.
const SLOTS: u16 = 4;

/// What the first reservation of a new volume gives.
const FIRST_RESERVATION: ReservedMount = ReservedMount {
    slot: MountSlot::new(0),
    operation_counter: 1,
};

/// The owner of a new file system that the guest of these tests answers.
const OWNER: FileSystemOwner = FileSystemOwner {
    uid: 4242,
    gid: 4343,
};

const ATTACH_FAILED: &str = "Could not attach the volume to the sandbox.";
const MOUNT_FAILED: &str = "Could not mount the volume in the sandbox.";
const PATH_NOT_EMPTY: &str = "The mount path in the sandbox is not empty.";
const OUTCOME_UNKNOWN: &str =
    "The sandbox did not confirm the mount in time, so its outcome is not known.";

fn mount(volume_id: PublicVolumeId, sandbox_id: PublicSandboxId, path: &str) -> VolumeMount {
    VolumeMount {
        volume_id,
        sandbox_id,
        path: path.to_owned(),
        subpath: None,
        access: VolumeAccess::Write,
    }
}

fn claimed(
    org_id: OrgId,
    operation_id: OperationId,
    mount: &VolumeMount,
) -> ClaimedPublicOperation {
    ClaimedPublicOperation {
        id: operation_id,
        org_id,
        actor_user_id: None,
        api_product: ApiProduct::Native,
        kind: OperationKind::AttachVolume,
        target_type: Some(OperationTargetType::Sandbox),
        target_id: Some(mount.sandbox_id.to_string()),
        payload: serde_json::to_value(mount).expect("a mount serializes"),
        attempts: 1,
        claim_generation: 1,
        traceparent: None,
        age_at_first_claim_secs: Some(0),
    }
}

/// One attempt of `executor` under a new claim of the operation in `store`.
/// For an attempt that ended the operation in the store the answer is that
/// end, read from the store, as the result that the driver would record.
async fn attempt(
    executor: &VolumeMountOperationExecutor,
    store: &InMemoryMountStateStore,
    operation: &ClaimedPublicOperation,
) -> OperationExecutionResult {
    let claim_token = store.claim(operation.id);
    let ended = match executor.execute(operation, &claim_token).await {
        OperationExecution::Result(result) => {
            // The end is the driver's to record: this attempt wrote none.
            assert!(!matches!(
                store.operation_end(operation.id),
                Some(end) if end.claim_token() == claim_token
            ));
            return *result;
        }
        OperationExecution::Ended(ended) => ended,
    };
    assert_eq!(store.claim_of(operation.id), None);
    let stored = store
        .operation_end(operation.id)
        .expect("the store holds the end that its call answered");
    assert_eq!(stored.claim_token(), claim_token);
    let result = OperationExecutionResult {
        state: OperationState::Succeeded,
        progress_message: String::new(),
        result_json: None,
        terminal_error_code: None,
        terminal_error_json: None,
        retry_after: None,
        requeue_reason: PublicOperationRequeueReason::TransientFailure,
    };
    match stored {
        StoredOperationEnd::Succeeded(OperationSuccess {
            progress_message,
            result_json,
            ..
        }) => {
            assert_eq!(ended, OperationEnd::Succeeded { duration_ms: 0.0 });
            OperationExecutionResult {
                progress_message,
                result_json: Some(result_json),
                ..result
            }
        }
        StoredOperationEnd::Failed(OperationFailure {
            progress_message,
            terminal_error_code,
            terminal_error_json,
            ..
        }) => {
            assert_eq!(
                ended,
                OperationEnd::Failed {
                    terminal_error_code: terminal_error_code.clone(),
                    duration_ms: 0.0,
                }
            );
            OperationExecutionResult {
                state: OperationState::Failed,
                progress_message,
                terminal_error_code: Some(terminal_error_code),
                terminal_error_json: Some(terminal_error_json),
                ..result
            }
        }
    }
}

/// What a call of the store answers when it ends a mount as failed with the
/// end of [`failure_under`].
fn ended_as_failed() -> Result<MountEnd, MountStateError> {
    Ok(MountEnd::Ended(OperationEnd::Failed {
        terminal_error_code: PublicErrorCode::OperationFailed,
        duration_ms: 0.0,
    }))
}

fn succeeded(result: &OperationExecutionResult, fixture: &Fixture) {
    assert_eq!(result.state, OperationState::Succeeded);
    assert_eq!(
        result.result_json,
        Some(json!({
            "type": "volume_mount",
            "volume_id": fixture.volume_id.to_string(),
            "sandbox_id": fixture.sandbox_id.to_string(),
        }))
    );
    assert_eq!(result.terminal_error_code, None);
    assert_eq!(result.terminal_error_json, None);
}

/// The operation waits for its next attempt, and the wait spends none of
/// its attempts.
fn requeued(result: &OperationExecutionResult) {
    assert_eq!(result.state, OperationState::Queued);
    assert_eq!(result.retry_after, Some(Duration::from_secs(5)));
    assert_eq!(
        result.requeue_reason,
        PublicOperationRequeueReason::WorkflowProgress
    );
    assert_eq!(result.terminal_error_code, None);
    assert_eq!(result.terminal_error_json, None);
}

fn sandbox_not_found(result: &OperationExecutionResult) {
    not_found(result, "sandbox not found");
}

fn volume_not_found(result: &OperationExecutionResult) {
    not_found(result, "volume not found");
}

fn not_found(result: &OperationExecutionResult, message: &str) {
    assert_eq!(result.state, OperationState::Failed);
    assert_eq!(result.terminal_error_code, Some(PublicErrorCode::NotFound));
    assert_eq!(
        result.terminal_error_json,
        Some(json!({"message": message}))
    );
}

#[tokio::test]
async fn a_first_mount_checks_the_path_makes_the_file_system_and_attaches_in_that_order() {
    let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
    let operation = fixture.reserved().await;
    assert_eq!(fixture.state(), fixture.attaching(&operation));
    assert_eq!(
        fixture.store.file_system(fixture.org_id, fixture.volume_id),
        None
    );

    let result = fixture.run(&operation).await;

    succeeded(&result, &fixture);
    assert_eq!(
        fixture.state(),
        VolumeState::Attached {
            latest_operation_id: operation.id,
            attachments: vec![fixture.attachment(&operation)],
        }
    );
    assert_eq!(
        fixture.node.calls(),
        fixture.calls(&operation, &[Step::Check, Step::Format, Step::Attach])
    );
    assert_eq!(
        fixture.store.file_system(fixture.org_id, fixture.volume_id),
        Some((fixture.filesystem_uuid(), true))
    );
    assert_eq!(
        fixture.store.asked_node(fixture.org_id, fixture.volume_id),
        Some(fixture.target.node_id)
    );
    assert_eq!(
        fixture.store.calls(),
        MountStateCalls {
            reserve: 1,
            reservation: 1,
            mark_node_asked: 1,
            confirm_formatted: 1,
            confirm: 1,
            ..MountStateCalls::default()
        }
    );
    // The call that recorded the mount ended the operation.
    assert!(matches!(
        fixture.store.operation_end(operation.id),
        Some(StoredOperationEnd::Succeeded(_))
    ));
}

/// Each call that ends a mount writes the state of the volume and the end of
/// the operation in one step. While the store does not answer that call it
/// holds neither, and the attempt after it writes both.
#[tokio::test]
async fn the_end_of_a_mount_and_the_end_of_its_operation_are_written_together_or_not_at_all() {
    // The call that ends the mount, and how many writes the store answers
    // before it.
    for (ending, writes_before) in [("confirm", 2), ("fail", 2), ("cancel", 0)] {
        let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
        match ending {
            "fail" => fixture.node.set_answer(FakeNodeAnswer::fails_at_mount()),
            "cancel" => fixture
                .node
                .set_check_path_answer(FakeNodeAnswer::Fails(VolumeMountNodeError::PathNotEmpty)),
            _ => {}
        }
        let operation = fixture.reserved().await;

        fixture.store.answer_records(writes_before);
        requeued(&fixture.run(&operation).await);

        let calls = fixture.store.calls();
        assert_eq!(calls.confirm + calls.fail + calls.cancel, 1, "{ending}");
        assert_eq!(fixture.state(), fixture.attaching(&operation), "{ending}");
        assert_eq!(fixture.store.operation_end(operation.id), None, "{ending}");

        fixture.store.set_records_unavailable(false);
        let result = fixture.run(&operation).await;

        let end = fixture.store.operation_end(operation.id);
        match ending {
            "confirm" => {
                succeeded(&result, &fixture);
                assert!(matches!(fixture.state(), VolumeState::Attached { .. }));
                assert!(matches!(end, Some(StoredOperationEnd::Succeeded(_))));
            }
            "fail" => {
                assert_eq!(
                    result.terminal_error_json,
                    Some(json!({"failure_reason": "mount_failed", "message": MOUNT_FAILED}))
                );
                assert!(matches!(fixture.state(), VolumeState::FailedBound { .. }));
                assert!(matches!(end, Some(StoredOperationEnd::Failed(_))));
            }
            _ => {
                assert_eq!(
                    result.terminal_error_json,
                    Some(json!({"failure_reason": "path_not_empty", "message": PATH_NOT_EMPTY}))
                );
                assert!(matches!(fixture.state(), VolumeState::Available { .. }));
                assert!(matches!(end, Some(StoredOperationEnd::Failed(_))));
            }
        }
    }
}

#[tokio::test]
async fn a_path_that_is_not_empty_ends_the_mount_before_the_node_is_asked_and_frees_the_volume() {
    let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
    fixture
        .node
        .set_check_path_answer(FakeNodeAnswer::Fails(VolumeMountNodeError::PathNotEmpty));

    let operation = fixture.fails("path_not_empty", PATH_NOT_EMPTY, None).await;

    assert_eq!(
        fixture.node.calls(),
        vec![FakeNodeCall::CheckPath(MountPathCheck {
            org_id: fixture.org_id,
            node_id: fixture.target.node_id,
            operation_id: operation.id,
            mount: fixture.mount(),
        })]
    );
    assert_eq!(
        fixture.store.file_system(fixture.org_id, fixture.volume_id),
        None
    );
}

#[tokio::test(start_paused = true)]
async fn a_path_check_that_fails_or_gets_no_answer_frees_the_volume() {
    let rows = [
        (
            FakeNodeAnswer::Fails(VolumeMountNodeError::CheckFailed {
                detail: NodeDetail("fake guest: no answer".to_owned()),
            }),
            1,
            Duration::ZERO,
        ),
        // A check that gets no answer is asked again, `PATH_CHECK_ASKS`
        // times in all, each for its whole deadline.
        (
            FakeNodeAnswer::NeverAnswers,
            PATH_CHECK_ASKS,
            PATH_CHECK_ASKS * VOLUME_MOUNT_CHECK_DEADLINE,
        ),
    ];
    for (answer, asks, waited) in rows {
        let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
        fixture.node.set_check_path_answer(answer);
        let started = tokio::time::Instant::now();

        // The test waits longer than the asks of the row and shorter than
        // one ask more, so an attempt that asks on fails here and does not
        // hang.
        let attempt = fixture.fails("mount_failed", MOUNT_FAILED, None);
        let longest = waited + VOLUME_MOUNT_CHECK_DEADLINE / 2;
        let Ok(operation) = tokio::time::timeout(longest, attempt).await else {
            panic!(
                "the attempt did not end after {asks} asks of the path: the node took {} calls",
                fixture.node.calls().len()
            );
        };

        assert_eq!(started.elapsed(), waited);
        let checks: Vec<Step> = (0..asks).map(|_| Step::Check).collect();
        assert_eq!(fixture.node.calls(), fixture.calls(&operation, &checks));
    }
}

#[tokio::test(start_paused = true)]
async fn a_check_that_gets_no_answer_is_asked_once_more_and_the_mount_goes_on() {
    let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
    fixture
        .node
        .answer_next_check_path(FakeNodeAnswer::NeverAnswers);
    let operation = fixture.reserved().await;
    let started = tokio::time::Instant::now();

    succeeded(&fixture.run(&operation).await, &fixture);

    assert_eq!(started.elapsed(), VOLUME_MOUNT_CHECK_DEADLINE);
    assert_eq!(
        fixture.node.calls(),
        fixture.calls(
            &operation,
            &[Step::Check, Step::Check, Step::Format, Step::Attach]
        )
    );
}

#[tokio::test]
async fn a_guest_with_no_default_user_ends_the_mount_before_the_node_is_asked() {
    let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
    fixture
        .node
        .set_check_path_answer(FakeNodeAnswer::Fails(VolumeMountNodeError::NoDefaultUser));

    let operation = fixture.fails("mount_failed", MOUNT_FAILED, None).await;

    assert_eq!(
        fixture.node.calls(),
        fixture.calls(&operation, &[Step::Check])
    );
    assert_eq!(
        fixture.store.file_system(fixture.org_id, fixture.volume_id),
        None
    );
}

#[tokio::test]
async fn a_repeat_of_the_format_carries_the_owner_that_the_store_holds_and_asks_no_guest() {
    let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
    let operation = fixture.reserved().await;
    // The first attempt asks the node for the file system and stops before
    // the store holds that it is made.
    fixture.store.answer_records(1);
    requeued(&fixture.run(&operation).await);
    fixture.store.set_records_unavailable(false);
    let first = fixture.calls(&operation, &[Step::Check, Step::Format]);
    assert_eq!(fixture.node.calls(), first);
    // The guest would now answer another user.
    fixture.node.set_default_user(FileSystemOwner {
        uid: 5151,
        gid: 5252,
    });

    succeeded(&fixture.run(&operation).await, &fixture);

    let next = fixture.calls(&operation, &[Step::Format, Step::Attach]);
    assert_eq!(fixture.node.calls(), [first, next].concat());
    assert_eq!(
        fixture.store.owner(fixture.org_id, fixture.volume_id),
        Some(OWNER)
    );
    assert_eq!(fixture.store.calls().mark_node_asked, 1);
}

#[tokio::test(start_paused = true)]
async fn every_failure_after_the_node_is_asked_leaves_the_volume_failed_bound() {
    use VolumeFailureReason::{AttachOutcomeUnknown, DeviceAttachFailed, MountFailed};
    let format_failed = VolumeMountNodeError::FormatFailed {
        detail: NodeDetail("fake node: no file system".to_owned()),
    };
    // The step that fails, how it fails, and the reason and the text of the
    // operation with the reason of the volume.
    let rows = [
        (
            Step::Format,
            FakeNodeAnswer::Fails(format_failed),
            ("device_attach_failed", ATTACH_FAILED, DeviceAttachFailed),
        ),
        (
            Step::Format,
            FakeNodeAnswer::Fails(VolumeMountNodeError::Superseded),
            (
                "attach_outcome_unknown",
                OUTCOME_UNKNOWN,
                AttachOutcomeUnknown,
            ),
        ),
        (
            Step::Format,
            FakeNodeAnswer::NeverAnswers,
            (
                "attach_outcome_unknown",
                OUTCOME_UNKNOWN,
                AttachOutcomeUnknown,
            ),
        ),
        (
            Step::Attach,
            FakeNodeAnswer::Fails(VolumeMountNodeError::PathNotEmpty),
            ("path_not_empty", PATH_NOT_EMPTY, MountFailed),
        ),
        (
            Step::Attach,
            FakeNodeAnswer::Fails(VolumeMountNodeError::NoFreeSlot),
            ("device_attach_failed", ATTACH_FAILED, DeviceAttachFailed),
        ),
        (
            Step::Attach,
            FakeNodeAnswer::fails_before_attach(),
            ("device_attach_failed", ATTACH_FAILED, DeviceAttachFailed),
        ),
        (
            Step::Attach,
            FakeNodeAnswer::fails_at_mount(),
            ("mount_failed", MOUNT_FAILED, MountFailed),
        ),
        (
            Step::Attach,
            FakeNodeAnswer::Fails(VolumeMountNodeError::Superseded),
            (
                "attach_outcome_unknown",
                OUTCOME_UNKNOWN,
                AttachOutcomeUnknown,
            ),
        ),
        (
            Step::Attach,
            FakeNodeAnswer::NeverAnswers,
            (
                "attach_outcome_unknown",
                OUTCOME_UNKNOWN,
                AttachOutcomeUnknown,
            ),
        ),
    ];
    for (step, answer, (reason, message, bound)) in rows {
        let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
        let steps: &[Step] = match step {
            Step::Format => {
                fixture.node.set_make_file_system_answer(answer);
                &[Step::Check, Step::Format]
            }
            _ => {
                fixture.node.set_answer(answer);
                &[Step::Check, Step::Format, Step::Attach]
            }
        };

        let operation = fixture.fails(reason, message, Some(bound)).await;

        assert_eq!(
            fixture.node.calls(),
            fixture.calls(&operation, steps),
            "{step:?} {reason}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn the_commands_to_the_node_share_one_deadline_that_starts_when_the_node_is_asked() {
    let fixture = Fixture::new(FakeNodeAnswer::NeverAnswers);
    fixture
        .node
        .set_check_path_answer(FakeNodeAnswer::SucceedsAfter(Duration::from_secs(20)));
    fixture
        .node
        .set_make_file_system_answer(FakeNodeAnswer::SucceedsAfter(Duration::from_secs(50)));
    let started = tokio::time::Instant::now();

    fixture
        .fails(
            "attach_outcome_unknown",
            OUTCOME_UNKNOWN,
            Some(VolumeFailureReason::AttachOutcomeUnknown),
        )
        .await;

    assert_eq!(
        started.elapsed(),
        Duration::from_secs(20) + VOLUME_MOUNT_NODE_DEADLINE
    );
    assert_eq!(fixture.node.calls().len(), 3);
}

#[tokio::test]
async fn a_volume_that_has_a_file_system_gets_no_second_one() {
    let filesystem_uuid = Uuid::now_v7();

    // An earlier mount made the file system.
    let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
    fixture.store.set_file_system(
        fixture.org_id,
        fixture.volume_id,
        filesystem_uuid,
        Some(OWNER),
    );
    let operation = fixture.reserved().await;

    succeeded(&fixture.run(&operation).await, &fixture);

    assert_eq!(fixture.filesystem_uuid(), filesystem_uuid);
    assert_eq!(
        fixture.node.calls(),
        fixture.calls(&operation, &[Step::Check, Step::Attach])
    );
    assert_eq!(fixture.store.calls().confirm_formatted, 0);

    // An earlier mount gave the volume its UUID, and the store does not hold
    // that the file system is made. The node is asked for that UUID again.
    let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
    fixture
        .store
        .set_file_system(fixture.org_id, fixture.volume_id, filesystem_uuid, None);
    let operation = fixture.reserved().await;

    succeeded(&fixture.run(&operation).await, &fixture);

    assert_eq!(
        fixture.store.file_system(fixture.org_id, fixture.volume_id),
        Some((filesystem_uuid, true))
    );
    assert_eq!(
        fixture.node.calls(),
        fixture.calls(&operation, &[Step::Check, Step::Format, Step::Attach])
    );
}

#[tokio::test]
async fn a_volume_made_for_another_owner_than_the_guest_answers_is_not_mounted() {
    let made_for = FileSystemOwner {
        uid: 5151,
        gid: 5252,
    };
    let filesystem_uuid = Uuid::now_v7();
    let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
    fixture.store.set_file_system(
        fixture.org_id,
        fixture.volume_id,
        filesystem_uuid,
        Some(made_for),
    );

    let operation = fixture.fails("mount_failed", MOUNT_FAILED, None).await;

    assert_eq!(
        fixture.node.calls(),
        vec![FakeNodeCall::CheckPath(MountPathCheck {
            org_id: fixture.org_id,
            node_id: fixture.target.node_id,
            operation_id: operation.id,
            mount: fixture.mount(),
        })]
    );
    assert_eq!(
        fixture.store.file_system(fixture.org_id, fixture.volume_id),
        Some((filesystem_uuid, true))
    );
    assert_eq!(
        fixture.store.owner(fixture.org_id, fixture.volume_id),
        Some(made_for)
    );
}

#[tokio::test]
async fn a_volume_freed_by_a_failed_mount_can_be_mounted_again() {
    let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
    fixture
        .node
        .set_check_path_answer(FakeNodeAnswer::Fails(VolumeMountNodeError::PathNotEmpty));
    fixture.fails("path_not_empty", PATH_NOT_EMPTY, None).await;
    fixture.node.set_check_path_answer(FakeNodeAnswer::Succeeds);

    let operation = fixture.reserved().await;
    let result = fixture.run(&operation).await;

    succeeded(&result, &fixture);
    assert_eq!(
        fixture.state(),
        VolumeState::Attached {
            latest_operation_id: operation.id,
            attachments: vec![fixture.attachment(&operation)],
        }
    );
}

#[tokio::test]
async fn an_unreadable_payload_makes_the_operation_wait_without_a_node_or_store_call() {
    let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
    let mut operation = fixture.reserved().await;
    let readable = operation.payload.clone();
    operation.payload = json!({"volume_id": fixture.volume_id.to_string()});

    // The attempt cannot tell which mount it would end, so it ends none and
    // the volume stays reserved for the operation.
    requeued(&fixture.run(&operation).await);

    assert_eq!(fixture.state(), fixture.attaching(&operation));
    assert_eq!(fixture.node.calls(), vec![]);
    assert_eq!(
        fixture.store.calls(),
        MountStateCalls {
            reserve: 1,
            ..MountStateCalls::default()
        }
    );

    // An attempt that reads the payload finishes the mount.
    operation.payload = readable;
    succeeded(&fixture.run(&operation).await, &fixture);
}

/// A refusal of the store ends the operation only where it tells that no
/// mount of the operation is left to end. After every other one the
/// operation waits for its next attempt.
#[test]
fn a_refusal_of_the_store_ends_the_operation_only_where_no_mount_is_left_to_end() {
    let org_id = OrgId::from_uuid(Uuid::now_v7());
    let mount = mount(
        PublicVolumeId::from_uuid(Uuid::now_v7()),
        PublicSandboxId::from_uuid(Uuid::now_v7()),
        "/data",
    );
    let operation = claimed(org_id, OperationId::new(), &mount);
    let refused = |error| -> OperationExecutionResult {
        super::store_refusal(error, "waiting", &operation, &mount).into()
    };

    for waits in [
        MountStateError::Unavailable,
        MountStateError::NodeAsked,
        MountStateError::ClaimLost,
        MountStateError::OtherNode,
        MountStateError::NotFormatted,
        MountStateError::SandboxGone,
    ] {
        requeued(&refused(waits));
    }

    let not_reserved = refused(MountStateError::NotReserved);
    assert_eq!(not_reserved.state, OperationState::Failed);
    assert_eq!(
        not_reserved.terminal_error_code,
        Some(PublicErrorCode::Internal)
    );
    volume_not_found(&refused(MountStateError::VolumeNotFound));
}

#[tokio::test]
async fn records_that_do_not_answer_requeue_the_operation_before_the_node_is_called() {
    let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
    let operation = fixture.reserved().await;

    fixture.store.set_unavailable(true);
    requeued(&fixture.run(&operation).await);

    fixture.store.set_unavailable(false);
    fixture
        .targets
        .set_answer(Err(MountTargetError::Unavailable));
    requeued(&fixture.run(&operation).await);

    assert_eq!(fixture.node.calls(), vec![]);
    assert_eq!(fixture.state(), fixture.attaching(&operation));
    assert_eq!(
        fixture.store.calls(),
        MountStateCalls {
            reserve: 1,
            reservation: 2,
            ..MountStateCalls::default()
        }
    );

    fixture.targets.set_answer(Ok(fixture.target));
    succeeded(&fixture.run(&operation).await, &fixture);
}

#[tokio::test]
async fn an_attempt_that_follows_a_stopped_one_goes_on_from_what_the_store_holds() {
    use Step::{Attach, Check, Format};
    // How many calls that record the store answers before it stops, the
    // calls to the node of the attempt that stops there, and the calls of
    // the attempt after it.
    let rows: [(usize, &[Step], &[Step]); 3] = [
        (0, &[Check], &[Check, Format, Attach]),
        (1, &[Check, Format], &[Format, Attach]),
        (2, &[Check, Format, Attach], &[Attach]),
    ];
    for (answered, stopped, next) in rows {
        let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
        let operation = fixture.reserved().await;

        fixture.store.answer_records(answered);
        requeued(&fixture.run(&operation).await);

        // The volume stays reserved until an outcome is recorded.
        assert_eq!(fixture.state(), fixture.attaching(&operation), "{answered}");
        assert_eq!(fixture.node.calls().len(), stopped.len(), "{answered}");

        fixture.store.set_records_unavailable(false);
        succeeded(&fixture.run(&operation).await, &fixture);

        assert!(matches!(fixture.state(), VolumeState::Attached { .. }));
        assert_eq!(
            fixture.node.calls(),
            [
                fixture.calls(&operation, stopped),
                fixture.calls(&operation, next)
            ]
            .concat(),
            "{answered}"
        );
    }
}

#[tokio::test]
async fn a_second_attempt_ends_with_the_outcome_the_first_one_recorded_and_calls_no_node() {
    let attached = Fixture::new(FakeNodeAnswer::Succeeds);
    let operation = attached.reserved().await;
    succeeded(&attached.run(&operation).await, &attached);
    let calls = attached.node.calls();

    let again = attached.run(&operation).await;

    succeeded(&again, &attached);
    assert!(matches!(attached.state(), VolumeState::Attached { .. }));
    assert_eq!(attached.node.calls(), calls);

    // The first attempt keeps the exact reason of the operation. A later
    // one has the reason of the volume only.
    let failed = Fixture::new(FakeNodeAnswer::Fails(VolumeMountNodeError::PathNotEmpty));
    let operation = failed
        .fails(
            "path_not_empty",
            PATH_NOT_EMPTY,
            Some(VolumeFailureReason::MountFailed),
        )
        .await;
    let calls = failed.node.calls();
    let first_end = failed.store.operation_end(operation.id);
    failed.node.set_answer(FakeNodeAnswer::Succeeds);

    let again = failed.run(&operation).await;

    assert_eq!(again.state, OperationState::Failed);
    assert_eq!(
        again.terminal_error_json,
        Some(json!({"failure_reason": "mount_failed", "message": MOUNT_FAILED}))
    );
    assert!(matches!(
        failed.state(),
        VolumeState::FailedBound {
            failure_reason: VolumeFailureReason::MountFailed,
            ..
        }
    ));
    assert_eq!(failed.node.calls(), calls);
    // The operation keeps the end that the store wrote with the outcome.
    assert!(first_end.is_some());
    assert_eq!(failed.store.operation_end(operation.id), first_end);

    // A mount that was cancelled gave its slot back, so the store holds no
    // reservation for a second attempt. That attempt fails before the node
    // is called again and leaves the volume as it is.
    let cancelled = Fixture::new(FakeNodeAnswer::Succeeds);
    cancelled
        .node
        .set_check_path_answer(FakeNodeAnswer::Fails(VolumeMountNodeError::PathNotEmpty));
    let operation = cancelled
        .fails("path_not_empty", PATH_NOT_EMPTY, None)
        .await;
    cancelled
        .node
        .set_check_path_answer(FakeNodeAnswer::Succeeds);

    let again = cancelled.run(&operation).await;

    assert_eq!(again.state, OperationState::Failed);
    assert_eq!(again.terminal_error_code, Some(PublicErrorCode::Internal));
    assert_eq!(cancelled.node.calls().len(), 1);
    assert_eq!(
        cancelled.state(),
        VolumeState::Available {
            latest_operation_id: Some(operation.id),
        }
    );
}

#[tokio::test]
async fn a_sandbox_on_another_node_than_the_one_asked_leaves_the_volume_failed_bound() {
    let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
    let operation = fixture.reserved().await;
    // The first attempt asks the node and stops.
    fixture.store.answer_records(1);
    requeued(&fixture.run(&operation).await);
    fixture.store.set_records_unavailable(false);
    let calls = fixture.node.calls();
    fixture.targets.set_answer(Ok(MountTarget {
        node_id: NodeId::from_uuid(Uuid::now_v7()),
    }));

    let result = fixture.run(&operation).await;

    assert_eq!(result.state, OperationState::Failed);
    assert_eq!(
        result.terminal_error_json,
        Some(json!({"failure_reason": "attach_outcome_unknown", "message": OUTCOME_UNKNOWN}))
    );
    assert_eq!(
        fixture.state(),
        VolumeState::FailedBound {
            latest_operation_id: operation.id,
            attachments: vec![fixture.attachment(&operation)],
            failure_reason: VolumeFailureReason::AttachOutcomeUnknown,
        }
    );
    assert_eq!(fixture.node.calls(), calls);
    assert_eq!(
        fixture.store.asked_node(fixture.org_id, fixture.volume_id),
        Some(fixture.target.node_id)
    );
}

#[tokio::test]
async fn a_mount_whose_sandbox_is_gone_fails_as_not_found_and_calls_no_node() {
    // Before the node is asked the volume is free again.
    let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
    let operation = fixture.reserved().await;
    fixture
        .targets
        .set_answer(Err(MountTargetError::SandboxNotFound));

    sandbox_not_found(&fixture.run(&operation).await);

    assert_eq!(
        fixture.state(),
        VolumeState::Available {
            latest_operation_id: Some(operation.id),
        }
    );
    assert_eq!(fixture.node.calls(), vec![]);
    assert_eq!(
        fixture.store.calls(),
        MountStateCalls {
            reserve: 1,
            reservation: 1,
            cancel: 1,
            ..MountStateCalls::default()
        }
    );

    // After that the volume stays bound. The attempt that stopped leaves
    // the next one to ask the node for the file system, when the store
    // answered one write, or to attach, when it answered two.
    for (answered, next) in [(1, Step::Format), (2, Step::Attach)] {
        let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
        let operation = fixture.reserved().await;
        fixture.store.answer_records(answered);
        requeued(&fixture.run(&operation).await);
        fixture.store.set_records_unavailable(false);
        let calls = fixture.node.calls();
        assert_eq!(calls.len(), answered + 1, "{next:?}");
        fixture
            .targets
            .set_answer(Err(MountTargetError::SandboxNotFound));

        sandbox_not_found(&fixture.run(&operation).await);

        assert_eq!(
            fixture.state(),
            VolumeState::FailedBound {
                latest_operation_id: operation.id,
                attachments: vec![fixture.attachment(&operation)],
                failure_reason: VolumeFailureReason::AttachOutcomeUnknown,
            },
            "{next:?}"
        );
        assert_eq!(fixture.node.calls(), calls, "{next:?}");
        assert_eq!(fixture.store.calls().cancel, 0, "{next:?}");
    }
}

/// The write of an attempt right before which something happens to its
/// mount.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Before {
    MarkNodeAsked,
    ConfirmFormatted,
    Confirm,
}

/// What happens to a mount between two steps of an attempt.
#[derive(Debug, Clone, Copy)]
enum Event {
    SandboxDeleted,
    /// Another claimant takes the operation of the mount.
    ClaimTaken,
    VolumeGone,
}

/// What the store and the node hold for a mount and its operation.
#[derive(Debug, Clone, PartialEq)]
struct Held {
    state: Option<VolumeState>,
    asked_node: Option<NodeId>,
    file_system: Option<(Uuid, bool)>,
    owner: Option<FileSystemOwner>,
    end: Option<StoredOperationEnd>,
    node_calls: Vec<FakeNodeCall>,
}

fn held(
    store: &InMemoryMountStateStore,
    node: &FakeVolumeMountNode,
    key: &MountReservationKey,
) -> Held {
    Held {
        state: store.state(key.org_id, key.volume_id),
        asked_node: store.asked_node(key.org_id, key.volume_id),
        file_system: store.file_system(key.org_id, key.volume_id),
        owner: store.owner(key.org_id, key.volume_id),
        end: store.operation_end(key.operation_id),
        node_calls: node.calls(),
    }
}

/// A store in which an event happens right before one write of an attempt.
struct InterruptedStore {
    store: Arc<InMemoryMountStateStore>,
    node: Arc<FakeVolumeMountNode>,
    sandbox_id: PublicSandboxId,
    before: Before,
    event: Event,
    /// What the store and the node held right after the event.
    held_after_event: Mutex<Option<Held>>,
}

impl InterruptedStore {
    /// The event, when `write` is the one that it comes before.
    fn interrupt(&self, write: Before, key: &MountReservationKey) {
        if write != self.before {
            return;
        }
        match self.event {
            Event::SandboxDeleted => self.store.delete_sandbox(key.org_id, self.sandbox_id),
            Event::ClaimTaken => {
                self.store.claim(key.operation_id);
            }
            Event::VolumeGone => self.store.remove_volume(key.org_id, key.volume_id),
        }
        *self
            .held_after_event
            .lock()
            .expect("the lock is not poisoned") = Some(held(&self.store, &self.node, key));
    }

    fn held_after_event(&self) -> Held {
        self.held_after_event
            .lock()
            .expect("the lock is not poisoned")
            .clone()
            .expect("the event happened")
    }
}

impl MountStateStore for InterruptedStore {
    fn reserve(
        &self,
        reservation: MountReservation,
    ) -> MountStateFuture<'_, ReservedMount, ReserveMountError> {
        self.store.reserve(reservation)
    }

    fn reservation(
        &self,
        key: MountReservationKey,
    ) -> MountStateFuture<'_, MountRecord, MountStateError> {
        self.store.reservation(key)
    }

    fn mark_node_asked(
        &self,
        key: MountReservationKey,
        claim_token: String,
        node_id: NodeId,
        new_filesystem_uuid: Uuid,
        owner: FileSystemOwner,
    ) -> MountStateFuture<'_, NodeAsked, MountStateError> {
        self.interrupt(Before::MarkNodeAsked, &key);
        self.store
            .mark_node_asked(key, claim_token, node_id, new_filesystem_uuid, owner)
    }

    fn confirm_formatted(
        &self,
        key: MountReservationKey,
        claim_token: String,
    ) -> MountStateFuture<'_, (), MountStateError> {
        self.interrupt(Before::ConfirmFormatted, &key);
        self.store.confirm_formatted(key, claim_token)
    }

    fn confirm(
        &self,
        key: MountReservationKey,
        end: OperationSuccess,
    ) -> MountStateFuture<'_, MountEnd, MountStateError> {
        self.interrupt(Before::Confirm, &key);
        self.store.confirm(key, end)
    }

    fn fail(
        &self,
        key: MountReservationKey,
        reason: VolumeFailureReason,
        end: OperationFailure,
    ) -> MountStateFuture<'_, MountEnd, MountStateError> {
        self.store.fail(key, reason, end)
    }

    fn cancel(
        &self,
        key: MountReservationKey,
        end: OperationFailure,
    ) -> MountStateFuture<'_, MountEnd, MountStateError> {
        self.store.cancel(key, end)
    }
}

/// Each write of an attempt that moves the mount on, with the number of
/// calls that the node took before it.
const WRITES: [(Before, usize); 3] = [
    (Before::MarkNodeAsked, 1),
    (Before::ConfirmFormatted, 2),
    (Before::Confirm, 3),
];

/// The sandbox is deleted right before each call that moves the mount on.
/// That call records nothing, the node is asked nothing after it, and the
/// mount ends: the volume is free when the node was not asked, and bound
/// when it was.
#[tokio::test]
async fn a_step_that_moves_a_mount_on_does_not_run_once_the_sandbox_is_deleted() {
    for (before, node_calls_before) in WRITES {
        let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
        let operation = fixture.reserved().await;
        let store = fixture.interrupted(before, Event::SandboxDeleted);
        let executor = fixture.executor_on(store.clone());

        sandbox_not_found(&attempt(&executor, &fixture.store, &operation).await);

        assert_eq!(
            store.held_after_event().node_calls.len(),
            node_calls_before,
            "{before:?}"
        );
        assert_eq!(fixture.node.calls().len(), node_calls_before, "{before:?}");
        let asked = fixture.store.asked_node(fixture.org_id, fixture.volume_id);
        let formatted = fixture
            .store
            .file_system(fixture.org_id, fixture.volume_id)
            .map(|(_, formatted)| formatted);
        let calls = fixture.store.calls();
        let bound = VolumeState::FailedBound {
            latest_operation_id: operation.id,
            attachments: vec![fixture.attachment(&operation)],
            failure_reason: VolumeFailureReason::AttachOutcomeUnknown,
        };
        match before {
            Before::MarkNodeAsked => {
                assert_eq!((asked, formatted), (None, None));
                assert_eq!(
                    fixture.state(),
                    VolumeState::Available {
                        latest_operation_id: Some(operation.id),
                    }
                );
                assert_eq!((calls.cancel, calls.fail, calls.confirm), (1, 0, 0));
            }
            Before::ConfirmFormatted => {
                assert_eq!(
                    (asked, formatted),
                    (Some(fixture.target.node_id), Some(false))
                );
                assert_eq!(fixture.state(), bound);
                assert_eq!((calls.cancel, calls.fail, calls.confirm), (0, 1, 0));
            }
            Before::Confirm => {
                assert_eq!(
                    (asked, formatted),
                    (Some(fixture.target.node_id), Some(true))
                );
                assert_eq!(fixture.state(), bound);
                assert_eq!((calls.cancel, calls.fail, calls.confirm), (0, 1, 1));
            }
        }
    }
}

/// What another attempt of the operation does beside this one: it cancels or
/// asks the node right after this one read the record of the mount, or it
/// records a failure of the mount right before this one records its own.
enum Meanwhile {
    Cancels,
    AsksNode(NodeId),
    Fails(VolumeFailureReason),
}

/// A store in which another attempt of the operation runs beside this one.
struct RacedStore {
    store: Arc<InMemoryMountStateStore>,
    meanwhile: Meanwhile,
}

impl MountStateStore for RacedStore {
    fn reserve(
        &self,
        reservation: MountReservation,
    ) -> MountStateFuture<'_, ReservedMount, ReserveMountError> {
        self.store.reserve(reservation)
    }

    fn reservation(
        &self,
        key: MountReservationKey,
    ) -> MountStateFuture<'_, MountRecord, MountStateError> {
        Box::pin(async move {
            let record = self.store.reservation(key.clone()).await;
            match self.meanwhile {
                // The other attempt took the operation over.
                Meanwhile::Cancels => {
                    let claim_token = self.store.claim(key.operation_id);
                    self.store.cancel(key, failure_under(&claim_token)).await?;
                }
                // The mark of the node is set under the claim of this
                // attempt.
                Meanwhile::AsksNode(node_id) => {
                    let claim_token = self
                        .store
                        .claim_of(key.operation_id)
                        .expect("the operation is claimed");
                    self.store
                        .mark_node_asked(key, claim_token, node_id, Uuid::now_v7(), OWNER)
                        .await?;
                }
                Meanwhile::Fails(_) => {}
            }
            record
        })
    }

    fn mark_node_asked(
        &self,
        key: MountReservationKey,
        claim_token: String,
        node_id: NodeId,
        new_filesystem_uuid: Uuid,
        owner: FileSystemOwner,
    ) -> MountStateFuture<'_, NodeAsked, MountStateError> {
        self.store
            .mark_node_asked(key, claim_token, node_id, new_filesystem_uuid, owner)
    }

    fn confirm_formatted(
        &self,
        key: MountReservationKey,
        claim_token: String,
    ) -> MountStateFuture<'_, (), MountStateError> {
        self.store.confirm_formatted(key, claim_token)
    }

    fn confirm(
        &self,
        key: MountReservationKey,
        end: OperationSuccess,
    ) -> MountStateFuture<'_, MountEnd, MountStateError> {
        self.store.confirm(key, end)
    }

    fn fail(
        &self,
        key: MountReservationKey,
        reason: VolumeFailureReason,
        end: OperationFailure,
    ) -> MountStateFuture<'_, MountEnd, MountStateError> {
        Box::pin(async move {
            if let Meanwhile::Fails(other) = &self.meanwhile {
                // The other attempt took the operation over.
                let claim_token = self.store.claim(key.operation_id);
                self.store
                    .fail(key.clone(), other.clone(), failure_under(&claim_token))
                    .await?;
            }
            self.store.fail(key, reason, end).await
        })
    }

    fn cancel(
        &self,
        key: MountReservationKey,
        end: OperationFailure,
    ) -> MountStateFuture<'_, MountEnd, MountStateError> {
        self.store.cancel(key, end)
    }
}

/// Another attempt of the operation records why the mount failed, and then
/// this attempt finds another failure. The volume keeps the reason that the
/// store holds, and the operation takes the reason of its volume and not the
/// one that this attempt found.
#[tokio::test]
async fn an_operation_takes_the_failure_that_another_attempt_recorded_for_its_volume() {
    use VolumeFailureReason::{AttachOutcomeUnknown, DeviceAttachFailed, MountFailed};

    // Each row: the failure that this attempt finds, the reason that the
    // other attempt recorded, and the failure of the operation.
    let rows = [
        (
            FakeNodeAnswer::fails_at_mount(),
            DeviceAttachFailed,
            ("device_attach_failed", ATTACH_FAILED),
        ),
        (
            FakeNodeAnswer::fails_at_mount(),
            AttachOutcomeUnknown,
            ("attach_outcome_unknown", OUTCOME_UNKNOWN),
        ),
        (
            FakeNodeAnswer::fails_before_attach(),
            MountFailed,
            ("mount_failed", MOUNT_FAILED),
        ),
    ];
    for (found, recorded, (reason, message)) in rows {
        let fixture = Fixture::new(found);
        let operation = fixture.reserved().await;
        let executor = fixture.executor_on(Arc::new(RacedStore {
            store: fixture.store.clone(),
            meanwhile: Meanwhile::Fails(recorded.clone()),
        }));

        let result = attempt(&executor, &fixture.store, &operation).await;

        assert_eq!(result.state, OperationState::Failed, "{reason}");
        assert_eq!(
            result.terminal_error_code,
            Some(PublicErrorCode::OperationFailed),
            "{reason}"
        );
        assert_eq!(
            result.terminal_error_json,
            Some(json!({"failure_reason": reason, "message": message}))
        );
        assert_eq!(
            fixture.state(),
            VolumeState::FailedBound {
                latest_operation_id: operation.id,
                attachments: vec![fixture.attachment(&operation)],
                failure_reason: recorded,
            },
            "{reason}"
        );
        let calls = fixture.store.calls();
        assert_eq!(
            (calls.fail, calls.cancel, calls.confirm),
            (2, 0, 0),
            "{reason}"
        );
    }
}

#[tokio::test]
async fn a_mount_that_another_attempt_cancelled_asks_the_node_for_no_change() {
    let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
    let operation = fixture.reserved().await;
    let executor = fixture.executor_on(Arc::new(RacedStore {
        store: fixture.store.clone(),
        meanwhile: Meanwhile::Cancels,
    }));

    let result = attempt(&executor, &fixture.store, &operation).await;

    assert_eq!(result.state, OperationState::Failed);
    assert_eq!(result.terminal_error_code, Some(PublicErrorCode::Internal));
    assert_eq!(
        result.terminal_error_json,
        Some(json!({"message": "The volume is not reserved for this operation."}))
    );
    assert_eq!(fixture.node.calls().len(), 1);
    assert!(matches!(
        fixture.node.calls()[0],
        FakeNodeCall::CheckPath(_)
    ));
    assert_eq!(
        fixture.state(),
        VolumeState::Available {
            latest_operation_id: Some(operation.id),
        }
    );
}

#[tokio::test]
async fn a_path_refusal_does_not_free_a_volume_whose_node_another_attempt_asked() {
    let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
    fixture
        .node
        .set_check_path_answer(FakeNodeAnswer::Fails(VolumeMountNodeError::PathNotEmpty));
    let operation = fixture.reserved().await;
    let executor = fixture.executor_on(Arc::new(RacedStore {
        store: fixture.store.clone(),
        meanwhile: Meanwhile::AsksNode(fixture.target.node_id),
    }));

    // This attempt read the record before the node was asked, so it checks
    // the path. Its cancel is refused: it frees no volume and it does not
    // end the operation, which stays with its claim.
    let result = attempt(&executor, &fixture.store, &operation).await;

    requeued(&result);
    assert_eq!(
        result.progress_message,
        "waiting for another attempt of the volume mount"
    );
    assert_eq!(fixture.store.calls().cancel, 1);
    assert_eq!(fixture.store.operation_end(operation.id), None);
    assert!(fixture.store.claim_of(operation.id).is_some());
    assert_eq!(fixture.state(), fixture.attaching(&operation));
    assert_eq!(
        fixture.node.calls(),
        fixture.calls(&operation, &[Step::Check])
    );

    // The next attempt finds the node asked, so it asks the guest no second
    // question. The guest refuses the path when it mounts, and that failure
    // binds the volume.
    fixture
        .node
        .set_answer(FakeNodeAnswer::Fails(VolumeMountNodeError::PathNotEmpty));
    let result = fixture.run(&operation).await;

    assert_eq!(
        result.terminal_error_json,
        Some(json!({"failure_reason": "path_not_empty", "message": PATH_NOT_EMPTY}))
    );
    assert_eq!(
        fixture.state(),
        VolumeState::FailedBound {
            latest_operation_id: operation.id,
            attachments: vec![fixture.attachment(&operation)],
            failure_reason: VolumeFailureReason::MountFailed,
        }
    );
    assert_eq!(
        fixture.node.calls(),
        fixture.calls(&operation, &[Step::Check, Step::Format, Step::Attach])
    );
}

#[tokio::test]
async fn the_store_keeps_the_first_node_uuid_and_owner_and_guards_confirm_and_cancel() {
    let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
    let operation = fixture.reserved().await;
    let store = &fixture.store;
    let key = fixture.key(&operation);
    let claim = store.claim(operation.id);
    let node_id = fixture.target.node_id;
    let filesystem_uuid = Uuid::now_v7();
    let asked = |formatted| NodeAsked {
        node_id,
        filesystem_uuid,
        owner: OWNER,
        formatted,
    };
    let other_owner = FileSystemOwner {
        uid: 5151,
        gid: 5252,
    };

    // Nothing is recorded for another operation or before the node is asked.
    let other = MountReservationKey {
        operation_id: OperationId::from_uuid(Uuid::now_v7()),
        ..key.clone()
    };
    assert_eq!(
        store
            .mark_node_asked(other, claim.clone(), node_id, filesystem_uuid, OWNER)
            .await,
        Err(MountStateError::NotReserved)
    );
    assert_eq!(
        store.confirm_formatted(key.clone(), claim.clone()).await,
        Err(MountStateError::NotReserved)
    );
    assert_eq!(
        store.confirm(key.clone(), success_under(&claim)).await,
        Err(MountStateError::NotFormatted)
    );
    assert_eq!(store.asked_node(fixture.org_id, fixture.volume_id), None);
    assert_eq!(store.file_system(fixture.org_id, fixture.volume_id), None);

    assert_eq!(
        store
            .mark_node_asked(key.clone(), claim.clone(), node_id, filesystem_uuid, OWNER)
            .await,
        Ok(asked(false))
    );
    // A second call keeps the first UUID and the first owner, and another
    // node is refused.
    assert_eq!(
        store
            .mark_node_asked(
                key.clone(),
                claim.clone(),
                node_id,
                Uuid::now_v7(),
                other_owner
            )
            .await,
        Ok(asked(false))
    );
    assert_eq!(
        store
            .mark_node_asked(
                key.clone(),
                claim.clone(),
                NodeId::from_uuid(Uuid::now_v7()),
                Uuid::now_v7(),
                OWNER
            )
            .await,
        Err(MountStateError::OtherNode)
    );
    assert_eq!(
        store.asked_node(fixture.org_id, fixture.volume_id),
        Some(node_id)
    );

    // The node is asked: no cancel. The file system is not made: no confirm.
    // A call that is refused ends no operation.
    assert_eq!(
        store.cancel(key.clone(), failure_under(&claim)).await,
        Err(MountStateError::NodeAsked)
    );
    assert_eq!(
        store.confirm(key.clone(), success_under(&claim)).await,
        Err(MountStateError::NotFormatted)
    );
    assert_eq!(fixture.state(), fixture.attaching(&operation));
    assert_eq!(store.operation_end(operation.id), None);
    assert_eq!(store.claim_of(operation.id), Some(claim.clone()));

    assert_eq!(
        store.confirm_formatted(key.clone(), claim.clone()).await,
        Ok(())
    );
    assert_eq!(
        store.reservation(key.clone()).await,
        Ok(MountRecord {
            reserved: FIRST_RESERVATION,
            made_for: Some(OWNER),
            node_asked: Some(asked(true)),
            outcome: None,
        })
    );
    assert_eq!(
        store.confirm(key, success_under(&claim)).await,
        Ok(MountEnd::Ended(OperationEnd::Succeeded {
            duration_ms: 0.0
        }))
    );
    assert_eq!(
        store.operation_end(operation.id),
        Some(StoredOperationEnd::Succeeded(success_under(&claim)))
    );
    assert_eq!(store.claim_of(operation.id), None);
}

#[tokio::test]
async fn an_operation_without_a_reservation_fails_and_changes_no_volume() {
    let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
    let operation = claimed(
        fixture.org_id,
        OperationId::from_uuid(Uuid::now_v7()),
        &fixture.mount(),
    );

    let result = fixture.run(&operation).await;

    assert_eq!(result.state, OperationState::Failed);
    assert_eq!(result.terminal_error_code, Some(PublicErrorCode::Internal));
    assert_eq!(
        result.terminal_error_json,
        Some(json!({"message": "The volume is not reserved for this operation."}))
    );
    assert_eq!(fixture.node.calls(), vec![]);
    assert_eq!(
        fixture.state(),
        VolumeState::Available {
            latest_operation_id: None
        }
    );
}

#[tokio::test]
async fn a_volume_is_reserved_for_one_mount_at_a_time_in_every_state_that_holds_one() {
    let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
    let operation = fixture.reserved().await;
    let second = MountReservation {
        org_id: fixture.org_id,
        operation_id: OperationId::from_uuid(Uuid::now_v7()),
        mount: mount(
            fixture.volume_id,
            PublicSandboxId::from_uuid(Uuid::now_v7()),
            "/other",
        ),
        slots: SLOTS,
    };

    // A mount in progress counts.
    let attaching = fixture.state();
    assert_eq!(
        fixture.store.reserve(second.clone()).await,
        Err(ReserveMountError::VolumeInUse)
    );
    assert_eq!(fixture.state(), attaching);

    fixture.run(&operation).await;
    let attached = fixture.state();
    assert_eq!(
        fixture.store.reserve(second.clone()).await,
        Err(ReserveMountError::VolumeInUse)
    );
    assert_eq!(fixture.state(), attached);

    let failed = Fixture::new(FakeNodeAnswer::fails_at_mount());
    let operation = failed.reserved().await;
    failed.run(&operation).await;
    let failed_bound = failed.state();
    assert!(matches!(failed_bound, VolumeState::FailedBound { .. }));
    assert_eq!(
        failed
            .store
            .reserve(MountReservation {
                org_id: failed.org_id,
                operation_id: OperationId::from_uuid(Uuid::now_v7()),
                mount: failed.mount(),
                slots: SLOTS,
            })
            .await,
        Err(ReserveMountError::VolumeInUse)
    );
    assert_eq!(failed.state(), failed_bound);
}

#[tokio::test]
async fn a_sandbox_mounts_several_volumes_unless_their_paths_overlap() {
    let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
    fixture.reserved().await;
    let reserve = |sandbox_id: PublicSandboxId, path: &'static str| {
        let volume_id = PublicVolumeId::from_uuid(Uuid::now_v7());
        fixture.store.add_volume(fixture.org_id, volume_id);
        let store = fixture.store.clone();
        let org_id = fixture.org_id;
        async move {
            let reserved = store
                .reserve(MountReservation {
                    org_id,
                    operation_id: OperationId::from_uuid(Uuid::now_v7()),
                    mount: mount(volume_id, sandbox_id, path),
                    slots: SLOTS,
                })
                .await;
            (reserved, store.state(org_id, volume_id))
        }
    };
    let available = Some(VolumeState::Available {
        latest_operation_id: None,
    });

    let (second, state) = reserve(fixture.sandbox_id, "/cache").await;
    assert_eq!(
        second,
        Ok(ReservedMount {
            slot: MountSlot::new(1),
            operation_counter: 1,
        })
    );
    assert!(matches!(state, Some(VolumeState::Attaching { .. })));

    for path in ["/data", "/data/inner", "/cache"] {
        let (overlap, state) = reserve(fixture.sandbox_id, path).await;
        assert_eq!(overlap, Err(ReserveMountError::PathOverlap), "{path}");
        assert_eq!(state, available, "{path}");
    }

    // The same path in another sandbox is another mount.
    let (elsewhere, _) = reserve(PublicSandboxId::from_uuid(Uuid::now_v7()), "/data").await;
    assert_eq!(
        elsewhere,
        Ok(ReservedMount {
            slot: MountSlot::new(0),
            operation_counter: 1,
        })
    );
}

#[tokio::test]
async fn a_reservation_is_made_only_for_a_volume_of_the_organization() {
    let fixture = Fixture::new(FakeNodeAnswer::Succeeds);

    let other_org = fixture
        .store
        .reserve(MountReservation {
            org_id: OrgId::from_uuid(Uuid::now_v7()),
            operation_id: OperationId::from_uuid(Uuid::now_v7()),
            mount: fixture.mount(),
            slots: SLOTS,
        })
        .await;

    assert_eq!(other_org, Err(ReserveMountError::VolumeNotFound));
    assert_eq!(
        fixture.state(),
        VolumeState::Available {
            latest_operation_id: None
        }
    );
}

#[tokio::test]
async fn cancel_frees_an_attaching_volume_and_never_one_that_is_attached_or_failed_bound() {
    let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
    let operation = fixture.reserved().await;
    let key = |operation_id| MountReservationKey {
        org_id: fixture.org_id,
        volume_id: fixture.volume_id,
        operation_id,
    };

    // Another operation does not hold the reservation.
    assert_eq!(
        fixture
            .store
            .cancel(
                key(OperationId::from_uuid(Uuid::now_v7())),
                failure_under("the claim of another operation")
            )
            .await,
        Err(MountStateError::NotReserved)
    );
    assert!(matches!(fixture.state(), VolumeState::Attaching { .. }));

    // A cancel after the end answers the outcome that is recorded, also
    // under a later claim, and the operation keeps its end.
    fixture.run(&operation).await;
    let attached = (fixture.state(), fixture.store.operation_end(operation.id));
    assert!(matches!(attached.1, Some(StoredOperationEnd::Succeeded(_))));
    let later = fixture.store.claim(operation.id);
    assert_eq!(
        fixture
            .store
            .cancel(key(operation.id), failure_under(&later))
            .await,
        Ok(MountEnd::Recorded(MountOutcome::Attached))
    );
    assert_eq!(
        (fixture.state(), fixture.store.operation_end(operation.id)),
        attached
    );

    let failed = Fixture::new(FakeNodeAnswer::fails_before_attach());
    let operation = failed.reserved().await;
    failed.run(&operation).await;
    let failed_bound = (failed.state(), failed.store.operation_end(operation.id));
    assert!(matches!(
        failed_bound.1,
        Some(StoredOperationEnd::Failed(_))
    ));
    let later = failed.store.claim(operation.id);
    assert_eq!(
        failed
            .store
            .cancel(failed.key(&operation), failure_under(&later))
            .await,
        Ok(MountEnd::Recorded(MountOutcome::FailedBound(
            VolumeFailureReason::DeviceAttachFailed
        )))
    );
    assert_eq!(
        (failed.state(), failed.store.operation_end(operation.id)),
        failed_bound
    );
}

/// How far the newer mount of a volume is when a command of the older one
/// arrives.
#[derive(Debug, Clone, Copy)]
enum Newer {
    Reserved,
    NodeAsked,
    Attached,
    FailedBound,
}

#[tokio::test]
async fn a_command_of_an_older_mount_changes_nothing_once_a_newer_one_holds_the_volume() {
    for newer in [
        Newer::Reserved,
        Newer::NodeAsked,
        Newer::Attached,
        Newer::FailedBound,
    ] {
        let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
        let store = &fixture.store;
        // The older mount held the volume and gave it back.
        let older = fixture.reserved().await;
        let claim = store.claim(older.id);
        assert_eq!(
            store
                .cancel(fixture.key(&older), failure_under(&claim))
                .await,
            ended_as_failed()
        );
        let operation = fixture.reserved().await;
        match newer {
            Newer::Reserved => {}
            Newer::NodeAsked => {
                // The attempt stops when the node is asked for the file
                // system and the store does not yet hold that it is made.
                store.answer_records(1);
                requeued(&fixture.run(&operation).await);
                store.set_records_unavailable(false);
            }
            Newer::Attached => succeeded(&fixture.run(&operation).await, &fixture),
            Newer::FailedBound => {
                fixture
                    .node
                    .set_answer(FakeNodeAnswer::Fails(VolumeMountNodeError::NoFreeSlot));
                let result = fixture.run(&operation).await;
                assert_eq!(result.state, OperationState::Failed, "{newer:?}");
            }
        }
        let snapshot = || async {
            (
                fixture.state(),
                store.reservation(fixture.key(&operation)).await,
                store.file_system(fixture.org_id, fixture.volume_id),
                store.owner(fixture.org_id, fixture.volume_id),
                fixture.node.calls(),
                store.operation_end(operation.id),
                store.operation_end(older.id),
            )
        };
        let before = snapshot().await;
        assert_eq!(
            before
                .1
                .as_ref()
                .map(|record| record.reserved.operation_counter),
            Ok(FIRST_RESERVATION.operation_counter + 1),
            "{newer:?}"
        );

        // The driver of the older operation runs once more.
        let result = fixture.run(&older).await;

        assert_eq!(result.state, OperationState::Failed, "{newer:?}");
        assert_eq!(
            result.terminal_error_json,
            Some(json!({"message": "The volume is not reserved for this operation."})),
            "{newer:?}"
        );
        // Each write of the store is refused for the older operation.
        let key = fixture.key(&older);
        let claim = store.claim(older.id);
        let other_owner = FileSystemOwner {
            uid: 5151,
            gid: 5252,
        };
        let refused = Err(MountStateError::NotReserved);
        assert_eq!(
            store
                .mark_node_asked(
                    key.clone(),
                    claim.clone(),
                    fixture.target.node_id,
                    Uuid::now_v7(),
                    other_owner
                )
                .await,
            Err(MountStateError::NotReserved),
            "{newer:?}"
        );
        assert_eq!(
            store.confirm_formatted(key.clone(), claim.clone()).await,
            Err(MountStateError::NotReserved),
            "{newer:?}"
        );
        assert_eq!(
            store.confirm(key.clone(), success_under(&claim)).await,
            refused,
            "{newer:?}"
        );
        assert_eq!(
            store
                .fail(
                    key.clone(),
                    VolumeFailureReason::MountFailed,
                    failure_under(&claim)
                )
                .await,
            refused,
            "{newer:?}"
        );
        assert_eq!(
            store.cancel(key, failure_under(&claim)).await,
            refused,
            "{newer:?}"
        );

        assert_eq!(snapshot().await, before, "{newer:?}");
    }
}

/// A write under a claim that does not hold the operation changes nothing:
/// not the volume, not the record of the mount, not the operation. The
/// attempt that made it asks the node for nothing after it.
#[tokio::test]
async fn a_write_under_a_claim_that_lost_the_operation_changes_nothing() {
    // Another claimant takes the operation right before each write of an
    // attempt that moves the mount on.
    for (before, node_calls_before) in WRITES {
        let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
        let operation = fixture.reserved().await;
        let store = fixture.interrupted(before, Event::ClaimTaken);
        let executor = fixture.executor_on(store.clone());

        let result = attempt(&executor, &fixture.store, &operation).await;

        requeued(&result);
        assert_eq!(
            result.progress_message, "the volume mount runs under another claim",
            "{before:?}"
        );
        let after_event = store.held_after_event();
        assert_eq!(
            after_event.node_calls.len(),
            node_calls_before,
            "{before:?}"
        );
        assert_eq!(after_event.end, None, "{before:?}");
        assert_eq!(fixture.held(&operation), after_event, "{before:?}");
        let calls = fixture.store.calls();
        assert_eq!(calls.fail + calls.cancel, 0, "{before:?}");
    }

    // Each write of the store, under the claim that held the operation
    // before the one that holds it now.
    let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
    let operation = fixture.reserved().await;
    let store = &fixture.store;
    let key = fixture.key(&operation);
    let node_id = fixture.target.node_id;
    let older = store.claim(operation.id);
    let newer = store.claim(operation.id);
    for node_asked in [false, true] {
        if node_asked {
            store
                .mark_node_asked(key.clone(), newer.clone(), node_id, Uuid::now_v7(), OWNER)
                .await
                .expect("the volume is reserved");
            store
                .confirm_formatted(key.clone(), newer.clone())
                .await
                .expect("the node is asked");
        }
        let before = fixture.held(&operation);
        let lost = Err(MountStateError::ClaimLost);

        assert_eq!(
            store
                .mark_node_asked(key.clone(), older.clone(), node_id, Uuid::now_v7(), OWNER)
                .await,
            Err(MountStateError::ClaimLost),
            "{node_asked}"
        );
        assert_eq!(
            store.confirm_formatted(key.clone(), older.clone()).await,
            Err(MountStateError::ClaimLost),
            "{node_asked}"
        );
        assert_eq!(
            store.confirm(key.clone(), success_under(&older)).await,
            lost,
            "{node_asked}"
        );
        assert_eq!(
            store
                .fail(
                    key.clone(),
                    VolumeFailureReason::MountFailed,
                    failure_under(&older)
                )
                .await,
            lost,
            "{node_asked}"
        );
        assert_eq!(
            store.cancel(key.clone(), failure_under(&older)).await,
            lost,
            "{node_asked}"
        );

        assert_eq!(fixture.held(&operation), before, "{node_asked}");
        assert_eq!(store.claim_of(operation.id), Some(newer.clone()));
    }
}

/// A mount whose volume is gone fails as not found. No volume is left to
/// change, so the store ends no operation, and the node is asked nothing
/// after the volume is gone.
#[tokio::test]
async fn a_mount_whose_volume_is_gone_fails_as_not_found_and_asks_the_node_no_more() {
    // The volume is gone before the attempt reads its reservation.
    let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
    let operation = fixture.reserved().await;
    fixture
        .store
        .remove_volume(fixture.org_id, fixture.volume_id);

    volume_not_found(&fixture.run(&operation).await);

    assert_eq!(fixture.node.calls(), vec![]);
    assert_eq!(fixture.store.operation_end(operation.id), None);

    // The volume is gone right before each write that moves the mount on.
    for (before, node_calls_before) in WRITES {
        let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
        let operation = fixture.reserved().await;
        let store = fixture.interrupted(before, Event::VolumeGone);
        let executor = fixture.executor_on(store.clone());

        volume_not_found(&attempt(&executor, &fixture.store, &operation).await);

        let after_event = store.held_after_event();
        assert_eq!(after_event.state, None, "{before:?}");
        assert_eq!(
            after_event.node_calls.len(),
            node_calls_before,
            "{before:?}"
        );
        assert_eq!(fixture.held(&operation), after_event, "{before:?}");
        assert_eq!(
            fixture.store.operation_end(operation.id),
            None,
            "{before:?}"
        );
    }
}

/// A repeat of a write that ended a mount answers the outcome that the
/// store holds, under the claim that ended it or under a later one, and
/// changes nothing: the operation keeps the end that the first call wrote.
#[tokio::test]
async fn a_repeat_of_a_write_of_the_store_gets_the_recorded_outcome_and_changes_nothing() {
    let other_reason = VolumeFailureReason::AttachOutcomeUnknown;

    // The file system is recorded as made, and the mount as attached.
    let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
    let operation = fixture.reserved().await;
    let store = &fixture.store;
    let key = fixture.key(&operation);
    let claim = store.claim(operation.id);
    store
        .mark_node_asked(
            key.clone(),
            claim.clone(),
            fixture.target.node_id,
            Uuid::now_v7(),
            OWNER,
        )
        .await
        .expect("the volume is reserved");
    assert_eq!(
        store.confirm_formatted(key.clone(), claim.clone()).await,
        Ok(())
    );
    let formatted = store.reservation(key.clone()).await;
    assert_eq!(
        store.confirm_formatted(key.clone(), claim.clone()).await,
        Ok(())
    );
    assert_eq!(store.reservation(key.clone()).await, formatted);

    assert_eq!(
        store.confirm(key.clone(), success_under(&claim)).await,
        Ok(MountEnd::Ended(OperationEnd::Succeeded {
            duration_ms: 0.0
        }))
    );
    let attached = (
        fixture.state(),
        store.reservation(key.clone()).await,
        store.operation_end(operation.id),
    );
    assert_eq!(
        attached.2,
        Some(StoredOperationEnd::Succeeded(success_under(&claim)))
    );
    let later = store.claim(operation.id);
    let recorded = Ok(MountEnd::Recorded(MountOutcome::Attached));
    assert_eq!(
        store.confirm(key.clone(), success_under(&claim)).await,
        recorded
    );
    assert_eq!(
        store
            .fail(key.clone(), other_reason.clone(), failure_under(&later))
            .await,
        recorded
    );
    assert_eq!(
        store.cancel(key.clone(), failure_under(&later)).await,
        recorded
    );
    assert_eq!(
        (
            fixture.state(),
            store.reservation(key.clone()).await,
            store.operation_end(operation.id),
        ),
        attached
    );

    // The mount is recorded as failed.
    let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
    let operation = fixture.reserved().await;
    let store = &fixture.store;
    let key = fixture.key(&operation);
    let claim = store.claim(operation.id);
    store
        .mark_node_asked(
            key.clone(),
            claim.clone(),
            fixture.target.node_id,
            Uuid::now_v7(),
            OWNER,
        )
        .await
        .expect("the volume is reserved");
    assert_eq!(
        store
            .fail(
                key.clone(),
                VolumeFailureReason::DeviceAttachFailed,
                failure_under(&claim)
            )
            .await,
        ended_as_failed()
    );
    let failed = (
        fixture.state(),
        store.reservation(key.clone()).await,
        store.operation_end(operation.id),
    );
    assert_eq!(
        failed.2,
        Some(StoredOperationEnd::Failed(failure_under(&claim)))
    );
    let later = store.claim(operation.id);
    let recorded = Ok(MountEnd::Recorded(MountOutcome::FailedBound(
        VolumeFailureReason::DeviceAttachFailed,
    )));
    assert_eq!(
        store
            .fail(key.clone(), other_reason.clone(), failure_under(&claim))
            .await,
        recorded
    );
    assert_eq!(
        store.confirm(key.clone(), success_under(&later)).await,
        recorded
    );
    assert_eq!(
        store.cancel(key.clone(), failure_under(&later)).await,
        recorded
    );
    assert_eq!(
        (
            fixture.state(),
            store.reservation(key.clone()).await,
            store.operation_end(operation.id),
        ),
        failed
    );

    // The mount is cancelled.
    let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
    let operation = fixture.reserved().await;
    let store = &fixture.store;
    let key = fixture.key(&operation);
    let claim = store.claim(operation.id);
    assert_eq!(
        store.cancel(key.clone(), failure_under(&claim)).await,
        ended_as_failed()
    );
    let cancelled = (fixture.state(), store.operation_end(operation.id));
    assert_eq!(
        cancelled.1,
        Some(StoredOperationEnd::Failed(failure_under(&claim)))
    );
    let later = store.claim(operation.id);
    let recorded = Ok(MountEnd::Recorded(MountOutcome::Cancelled));
    assert_eq!(
        store.cancel(key.clone(), failure_under(&claim)).await,
        recorded
    );
    assert_eq!(
        store.confirm(key.clone(), success_under(&later)).await,
        recorded
    );
    assert_eq!(
        store
            .fail(key.clone(), other_reason, failure_under(&later))
            .await,
        recorded
    );
    assert_eq!(
        (fixture.state(), store.operation_end(operation.id)),
        cancelled
    );
    assert_eq!(
        store.reservation(key).await,
        Err(MountStateError::NotReserved)
    );
}

/// How another attempt of the operation ends the mount.
#[derive(Debug, Clone)]
enum OtherEnd {
    Mounts,
    Fails(VolumeFailureReason),
    Cancels,
}

impl OtherEnd {
    /// The call of the store that ends the mount this way.
    fn call(&self) -> EndingCall {
        match self {
            Self::Mounts => EndingCall::Confirm,
            Self::Fails(_) => EndingCall::Fail,
            Self::Cancels => EndingCall::Cancel,
        }
    }
}

/// A call of the store that ends a mount.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EndingCall {
    Confirm,
    Fail,
    Cancel,
}

/// A store in which another attempt takes the operation over and ends its
/// mount right before the call with which this attempt ends it.
struct OutrunStore {
    store: Arc<InMemoryMountStateStore>,
    node: Arc<FakeVolumeMountNode>,
    node_id: NodeId,
    other: OtherEnd,
    /// The claim of the other attempt, and what the store and the node held
    /// right after that attempt ended the mount.
    after_other: Mutex<Option<(String, Held)>>,
}

impl OutrunStore {
    /// The other attempt, once. Before its end it takes each step that the
    /// store wants for that end and that this attempt did not take.
    async fn other_ends(&self, key: &MountReservationKey) {
        let ended = self
            .after_other
            .lock()
            .expect("the lock is not poisoned")
            .is_some();
        if ended {
            return;
        }
        let store = &self.store;
        let claim_token = store.claim(key.operation_id);
        let asked = store.asked_node(key.org_id, key.volume_id).is_some();
        if !asked && !matches!(self.other, OtherEnd::Cancels) {
            store
                .mark_node_asked(
                    key.clone(),
                    claim_token.clone(),
                    self.node_id,
                    Uuid::now_v7(),
                    OWNER,
                )
                .await
                .expect("the other attempt holds the operation");
        }
        let formatted = store
            .file_system(key.org_id, key.volume_id)
            .is_some_and(|(_, formatted)| formatted);
        if !formatted && matches!(self.other, OtherEnd::Mounts) {
            store
                .confirm_formatted(key.clone(), claim_token.clone())
                .await
                .expect("the node is asked");
        }
        let end = match &self.other {
            OtherEnd::Mounts => {
                store
                    .confirm(key.clone(), success_under(&claim_token))
                    .await
            }
            OtherEnd::Fails(reason) => {
                store
                    .fail(key.clone(), reason.clone(), failure_under(&claim_token))
                    .await
            }
            OtherEnd::Cancels => store.cancel(key.clone(), failure_under(&claim_token)).await,
        };
        assert!(matches!(end, Ok(MountEnd::Ended(_))), "{end:?}");
        *self.after_other.lock().expect("the lock is not poisoned") =
            Some((claim_token, held(store, &self.node, key)));
    }

    fn after_other(&self) -> (String, Held) {
        self.after_other
            .lock()
            .expect("the lock is not poisoned")
            .clone()
            .expect("the other attempt ended the mount")
    }
}

impl MountStateStore for OutrunStore {
    fn reserve(
        &self,
        reservation: MountReservation,
    ) -> MountStateFuture<'_, ReservedMount, ReserveMountError> {
        self.store.reserve(reservation)
    }

    fn reservation(
        &self,
        key: MountReservationKey,
    ) -> MountStateFuture<'_, MountRecord, MountStateError> {
        self.store.reservation(key)
    }

    fn mark_node_asked(
        &self,
        key: MountReservationKey,
        claim_token: String,
        node_id: NodeId,
        new_filesystem_uuid: Uuid,
        owner: FileSystemOwner,
    ) -> MountStateFuture<'_, NodeAsked, MountStateError> {
        self.store
            .mark_node_asked(key, claim_token, node_id, new_filesystem_uuid, owner)
    }

    fn confirm_formatted(
        &self,
        key: MountReservationKey,
        claim_token: String,
    ) -> MountStateFuture<'_, (), MountStateError> {
        self.store.confirm_formatted(key, claim_token)
    }

    fn confirm(
        &self,
        key: MountReservationKey,
        end: OperationSuccess,
    ) -> MountStateFuture<'_, MountEnd, MountStateError> {
        Box::pin(async move {
            self.other_ends(&key).await;
            self.store.confirm(key, end).await
        })
    }

    fn fail(
        &self,
        key: MountReservationKey,
        reason: VolumeFailureReason,
        end: OperationFailure,
    ) -> MountStateFuture<'_, MountEnd, MountStateError> {
        Box::pin(async move {
            self.other_ends(&key).await;
            self.store.fail(key, reason, end).await
        })
    }

    fn cancel(
        &self,
        key: MountReservationKey,
        end: OperationFailure,
    ) -> MountStateFuture<'_, MountEnd, MountStateError> {
        Box::pin(async move {
            self.other_ends(&key).await;
            self.store.cancel(key, end).await
        })
    }
}

/// Another attempt takes the operation over and ends its mount while this
/// one works. The call with which this attempt then ends the mount is a
/// repeat of an end, and the store answers the outcome that it holds. The
/// attempt answers that outcome for its operation and changes nothing. Its
/// operation keeps the exact reason of its own failure when the store holds
/// the same failure for the volume, or holds the volume as free again.
#[tokio::test]
async fn an_attempt_that_another_one_outran_answers_the_recorded_outcome_and_changes_nothing() {
    use EndingCall::{Cancel, Confirm, Fail};
    use VolumeFailureReason::{DeviceAttachFailed, MountFailed};

    // Each row: the call with which this attempt ends its mount, how the
    // other attempt ended it, and the failure that this attempt answers for
    // its operation (none: the operation succeeded).
    let rows = [
        (Confirm, OtherEnd::Mounts, None),
        (
            Confirm,
            OtherEnd::Fails(DeviceAttachFailed),
            Some(("device_attach_failed", ATTACH_FAILED)),
        ),
        // This attempt found the path not empty after the node was asked,
        // which binds the volume as `mount_failed`.
        (
            Fail,
            OtherEnd::Fails(MountFailed),
            Some(("path_not_empty", PATH_NOT_EMPTY)),
        ),
        (
            Fail,
            OtherEnd::Fails(DeviceAttachFailed),
            Some(("device_attach_failed", ATTACH_FAILED)),
        ),
        (Fail, OtherEnd::Mounts, None),
        // This attempt found the path not empty before the node was asked,
        // which frees the volume.
        (
            Cancel,
            OtherEnd::Cancels,
            Some(("path_not_empty", PATH_NOT_EMPTY)),
        ),
        (
            Cancel,
            OtherEnd::Fails(MountFailed),
            Some(("mount_failed", MOUNT_FAILED)),
        ),
        (Cancel, OtherEnd::Mounts, None),
    ];
    for (own, other, failure) in rows {
        let row = format!("{own:?} after the other attempt {other:?}");
        let fixture = Fixture::new(match own {
            Fail => FakeNodeAnswer::Fails(VolumeMountNodeError::PathNotEmpty),
            Confirm | Cancel => FakeNodeAnswer::Succeeds,
        });
        if own == Cancel {
            fixture
                .node
                .set_check_path_answer(FakeNodeAnswer::Fails(VolumeMountNodeError::PathNotEmpty));
        }
        let operation = fixture.reserved().await;
        let store = Arc::new(OutrunStore {
            store: fixture.store.clone(),
            node: fixture.node.clone(),
            node_id: fixture.target.node_id,
            other: other.clone(),
            after_other: Mutex::new(None),
        });
        let executor = fixture.executor_on(store.clone());

        let result = attempt(&executor, &fixture.store, &operation).await;

        match failure {
            None => {
                assert_eq!(result.state, OperationState::Succeeded, "{row}");
                succeeded(&result, &fixture);
            }
            Some((reason, message)) => {
                assert_eq!(result.state, OperationState::Failed, "{row}");
                assert_eq!(
                    result.terminal_error_code,
                    Some(PublicErrorCode::OperationFailed),
                    "{row}"
                );
                assert_eq!(
                    result.terminal_error_json,
                    Some(json!({"failure_reason": reason, "message": message})),
                    "{row}"
                );
                assert_eq!(result.result_json, None, "{row}");
            }
        }
        assert_eq!(result.retry_after, None, "{row}");
        // This attempt made its call, after the one of the other attempt.
        let calls = fixture.store.calls();
        let made = |call| usize::from(own == call) + usize::from(other.call() == call);
        assert_eq!(
            (calls.confirm, calls.fail, calls.cancel),
            (made(Confirm), made(Fail), made(Cancel)),
            "{row}"
        );
        // The call changed nothing: the volume, the operation and the node
        // are as the other attempt left them, and the operation has the end
        // that the other attempt wrote.
        let (other_claim, after_other) = store.after_other();
        assert_eq!(fixture.held(&operation), after_other, "{row}");
        assert_eq!(
            after_other
                .end
                .as_ref()
                .map(StoredOperationEnd::claim_token),
            Some(other_claim.as_str()),
            "{row}"
        );
        assert_eq!(fixture.store.claim_of(operation.id), None, "{row}");
    }
}

#[tokio::test]
async fn the_uuid_of_a_file_system_goes_to_a_node_in_lower_case_with_hyphens() {
    // The rule of the guest for this value: five groups of 8, 4, 4, 4 and 12
    // digits, each digit one of 0-9 and a-f.
    fn guest_takes(text: &str) -> bool {
        let groups: Vec<&str> = text.split('-').collect();
        groups.iter().map(|group| group.len()).eq([8, 4, 4, 4, 12])
            && groups.iter().all(|group| {
                group
                    .bytes()
                    .all(|digit| matches!(digit, b'0'..=b'9' | b'a'..=b'f'))
            })
    }
    let fixture = Fixture::new(FakeNodeAnswer::Succeeds);
    let operation = fixture.reserved().await;
    succeeded(&fixture.run(&operation).await, &fixture);
    let with_letters = Uuid::from_u128(0xABCD_EF01_2345_6789_ABCD_EF01_2345_6789);

    // The UUID that the driver made for the volume, and one with letters.
    for filesystem_uuid in [fixture.filesystem_uuid(), with_letters] {
        let text = filesystem_uuid_text(filesystem_uuid);
        assert!(guest_takes(&text), "{text}");
        assert_eq!(text.parse::<Uuid>().ok(), Some(filesystem_uuid));
    }
    for refused in [
        with_letters.simple().to_string(),
        with_letters.urn().to_string(),
        with_letters.hyphenated().to_string().to_uppercase(),
    ] {
        assert!(!guest_takes(&refused), "{refused}");
    }
}

#[test]
fn the_text_of_a_node_failure_holds_no_detail_of_the_node() {
    let detail = "mount: /secret-project/client-name: wrong fs type".to_owned();
    for error in [
        VolumeMountNodeError::CheckFailed {
            detail: NodeDetail(detail.clone()),
        },
        VolumeMountNodeError::FormatFailed {
            detail: NodeDetail(detail.clone()),
        },
        VolumeMountNodeError::AttachFailed {
            detail: NodeDetail(detail.clone()),
        },
        VolumeMountNodeError::MountFailed {
            detail: NodeDetail(detail.clone()),
        },
    ] {
        // The driver writes the `Debug` text of a failure in its log.
        let logged = format!("{:?}", MountFailure::Node(&error));
        for text in [logged, format!("{error:?}"), error.to_string()] {
            assert!(!text.contains("secret-project"), "{text}");
            assert!(!text.contains("client-name"), "{text}");
        }
    }
}

/// A log line shows that the node gave a detail, and nothing of its text.
#[test]
fn the_debug_text_of_a_node_detail_is_the_name_of_its_type_alone() {
    let detail = NodeDetail("mount: /secret-project/client-name: wrong fs type".to_owned());

    assert_eq!(format!("{detail:?}"), "NodeDetail(..)");
}

#[test]
fn the_debug_text_of_a_mount_holds_neither_path() {
    let mut mount = mount(
        PublicVolumeId::from_uuid(Uuid::now_v7()),
        PublicSandboxId::from_uuid(Uuid::now_v7()),
        "/secret-project",
    );
    mount.subpath = Some("client-name".to_owned());

    let text = format!("{mount:?}");

    assert!(!text.contains("secret-project"), "{text}");
    assert!(!text.contains("client-name"), "{text}");
    assert!(text.contains(&mount.volume_id.to_string()), "{text}");
}
