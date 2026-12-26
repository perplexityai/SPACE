//! The mount on the operation store of the API. The request stores a real
//! operation, the executor runs it as the dispatcher does, and the two GET
//! calls show how it ended. The state of the volume and the node are the
//! stand-ins of the other tests.

use std::{sync::Arc, time::Duration};

use axum::{
    Router,
    body::Body,
    http::{Method, Request, StatusCode, header},
};
use http_body_util::BodyExt;
use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_db_test_fixtures::TestDbResult;
use pplx_space_public_api::{OperationId, OperationKind, PublicSandboxId, PublicVolumeId};
use pplx_space_sql_locator::sql;
use serde_json::{Value, json};
use tower::ServiceExt;
use uuid::Uuid;

use super::{Fixture, KEY, OTHER_ORG_KEY, body, post_raw, seed_key};
use crate::{
    public_operation_driver::{
        OperationExecution, OperationExecutionConfig, OperationExecutor, drive_claimed_execution,
    },
    public_operations::{
        ClaimLimits, ClaimPublicOperations, ClaimedPublicOperation, CompleteClaimedPublicOperation,
        CreatePublicOperationResult, FailClaimedPublicOperation, PublicOperationClaim,
        PublicOperationStore,
    },
    public_volume_mount_operations::{
        FileSystemOwner, MountEnd, MountRecord, MountReservation, MountReservationKey,
        MountStateError, MountStateFuture, MountStateStore, MountTarget, MountTargetError,
        NodeAsked, OperationFailure, OperationSuccess, ReserveMountError, ReservedMount,
        VolumeFailureReason, VolumeMountNodeError, VolumeMountOperationExecutor,
        admission::{
            MountAdmission, MountAdmissionRequest, MountAdmissionStore, MountAdmissionUnavailable,
            mount_operation, refused_reservation,
        },
        fakes::{
            FakeMountTargets, FakeNodeAnswer, FakeVolumeMountNode, InMemoryMountStateStore,
            StoredOperationEnd,
        },
    },
    routes::hidden_operations::EnabledOrgs,
};

/// The number of slots that the mounts of these tests choose from.
const SLOTS: u16 = 2;

/// How long the node of these tests has for its answer.
const NODE_DEADLINE: Duration = Duration::from_millis(50);

/// Admission that stores the operation where the API stores every operation
/// and reserves the volume in memory. The two are not one step here, as they
/// are in a deployment, so it serves only requests whose volume is free.
struct StoredAdmission {
    operations: PublicOperationStore,
    mounts: Arc<InMemoryMountStateStore>,
}

impl MountAdmissionStore for StoredAdmission {
    fn admit(
        &self,
        request: MountAdmissionRequest,
    ) -> MountStateFuture<'_, MountAdmission, MountAdmissionUnavailable> {
        Box::pin(async move {
            let sandbox_id = request.sandbox_id.to_string();
            let created = self
                .operations
                .create_operation(mount_operation(&request, &sandbox_id))
                .await
                .map_err(|_| MountAdmissionUnavailable)?;
            let operation_id = match created {
                CreatePublicOperationResult::Created(operation_id) => operation_id,
                CreatePublicOperationResult::Existing(operation_id) => {
                    return Ok(MountAdmission::Replayed { operation_id });
                }
                CreatePublicOperationResult::IdempotencyConflict { .. } => {
                    return Ok(MountAdmission::IdempotencyConflict);
                }
                CreatePublicOperationResult::AdmissionDenied => {
                    unreachable!("this create has no admission check")
                }
            };
            let reservation = MountReservation {
                org_id: request.org_id,
                operation_id,
                mount: request.mount(),
                slots: SLOTS,
            };
            match self.mounts.reserve(reservation).await {
                Ok(_) => Ok(MountAdmission::Accepted { operation_id }),
                Err(error) => refused_reservation(error),
            }
        })
    }
}

/// The state of the mounts in memory, with the operations where the API
/// stores every operation. A call that ends a mount in memory writes the end
/// that it carries to the operation of the API. The two are not one step
/// here, as they are in a deployment, so it serves only a run that nothing
/// stops between the two.
struct StoredMounts {
    operations: PublicOperationStore,
    mounts: Arc<InMemoryMountStateStore>,
}

impl StoredMounts {
    /// Write the end that a call wrote in memory to the operation of the
    /// API, under the claim that the call carried.
    async fn stored(
        &self,
        operation_id: OperationId,
        ended: Result<MountEnd, MountStateError>,
    ) -> Result<MountEnd, MountStateError> {
        if !matches!(ended, Ok(MountEnd::Ended(_))) {
            return ended;
        }
        let end = self
            .mounts
            .operation_end(operation_id)
            .expect("the call that ended the mount wrote the end of its operation");
        let written = match end {
            StoredOperationEnd::Succeeded(OperationSuccess {
                claim_token,
                progress_message,
            }) => {
                // A mount has no result: JSON null ends the operation with
                // none.
                self.operations
                    .complete_claimed_operation_with_duration(CompleteClaimedPublicOperation {
                        claim_token,
                        operation_id,
                        progress_message,
                        result_json: Value::Null,
                    })
                    .await
            }
            StoredOperationEnd::Failed(OperationFailure {
                claim_token,
                progress_message,
                terminal_error_code,
                terminal_error_json,
            }) => {
                self.operations
                    .fail_claimed_operation_with_duration(FailClaimedPublicOperation {
                        claim_token,
                        operation_id,
                        progress_message,
                        terminal_error_code,
                        terminal_error_json,
                    })
                    .await
            }
        };
        assert!(
            matches!(written, Ok(Some(_))),
            "the claim of the call holds the operation in the store of the API"
        );
        ended
    }
}

impl MountStateStore for StoredMounts {
    fn reserve(
        &self,
        reservation: MountReservation,
    ) -> MountStateFuture<'_, ReservedMount, ReserveMountError> {
        self.mounts.reserve(reservation)
    }

    fn reservation(
        &self,
        key: MountReservationKey,
    ) -> MountStateFuture<'_, MountRecord, MountStateError> {
        self.mounts.reservation(key)
    }

    fn mark_node_asked(
        &self,
        key: MountReservationKey,
        claim_token: String,
        node_id: NodeId,
        new_filesystem_uuid: Uuid,
        owner: FileSystemOwner,
    ) -> MountStateFuture<'_, NodeAsked, MountStateError> {
        self.mounts
            .mark_node_asked(key, claim_token, node_id, new_filesystem_uuid, owner)
    }

    fn confirm_formatted(
        &self,
        key: MountReservationKey,
        claim_token: String,
    ) -> MountStateFuture<'_, (), MountStateError> {
        self.mounts.confirm_formatted(key, claim_token)
    }

    fn confirm(
        &self,
        key: MountReservationKey,
        end: OperationSuccess,
    ) -> MountStateFuture<'_, MountEnd, MountStateError> {
        Box::pin(async move {
            let operation_id = key.operation_id;
            let ended = self.mounts.confirm(key, end).await;
            self.stored(operation_id, ended).await
        })
    }

    fn fail(
        &self,
        key: MountReservationKey,
        reason: VolumeFailureReason,
        end: OperationFailure,
    ) -> MountStateFuture<'_, MountEnd, MountStateError> {
        Box::pin(async move {
            let operation_id = key.operation_id;
            let ended = self.mounts.fail(key, reason, end).await;
            self.stored(operation_id, ended).await
        })
    }

    fn cancel(
        &self,
        key: MountReservationKey,
        end: OperationFailure,
    ) -> MountStateFuture<'_, MountEnd, MountStateError> {
        Box::pin(async move {
            let operation_id = key.operation_id;
            let ended = self.mounts.cancel(key, end).await;
            self.stored(operation_id, ended).await
        })
    }
}

async fn get(app: &Router, bearer: &str, uri: &str) -> (StatusCode, Value) {
    let request = Request::builder()
        .method(Method::GET)
        .uri(uri)
        .header(header::AUTHORIZATION, format!("Bearer {bearer}"))
        .body(Body::empty())
        .expect("a request");
    let response = app.clone().oneshot(request).await.expect("a response");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("a body")
        .to_bytes();
    (status, serde_json::from_slice(&bytes).expect("a JSON body"))
}

/// A mount of a new volume at `/data` of a new sandbox, accepted under the
/// key `key-1` and not yet run.
struct Requested {
    fixture: Fixture,
    app: Router,
    operations: PublicOperationStore,
    sandbox_id: PublicSandboxId,
    volume_id: PublicVolumeId,
    operation_id: OperationId,
}

impl Requested {
    async fn new() -> TestDbResult<Self> {
        let fixture = Fixture::new().await?;
        let operations = PublicOperationStore::new(fixture.db.pool.clone());
        let admission = Arc::new(StoredAdmission {
            operations: operations.clone(),
            mounts: fixture.mounts.clone(),
        });
        let app = fixture
            .app_on(EnabledOrgs::All, true, Some(admission))
            .await?;
        let sandbox_id = fixture.sandbox().await?;
        let volume_id = fixture.volume();
        let mut requested = Self {
            fixture,
            app,
            operations,
            sandbox_id,
            volume_id,
            operation_id: OperationId::new(),
        };
        let (status, accepted) = requested.post("key-1", "/data").await;
        assert_eq!(status, StatusCode::ACCEPTED, "{accepted}");
        assert_eq!(accepted["sandbox_id"], json!(sandbox_id));
        requested.operation_id = serde_json::from_value(accepted["operation_id"].clone())?;
        Ok(requested)
    }

    /// Ask for the mount of the volume at `path`.
    async fn post(&self, key: &str, path: &str) -> (StatusCode, Value) {
        post_raw(
            &self.app,
            KEY,
            &self.sandbox_id.to_string(),
            Some(key),
            &body(self.volume_id, path).to_string(),
        )
        .await
    }

    /// Claim the mount operations that wait, as the dispatcher does.
    async fn claim(&self) -> TestDbResult<PublicOperationClaim> {
        Ok(self
            .operations
            .claim_operations(ClaimPublicOperations {
                limits: ClaimLimits::any(8),
                claim_stale_after: Duration::from_secs(60),
                claimable_kinds: &[OperationKind::AttachVolume],
            })
            .await?)
    }

    /// Run the operation as the dispatcher does, with a node that answers
    /// in the way of `node`. The run holds the operation under the claim of
    /// the store of the API, and the call that ends the mount ends it there.
    async fn run(&self, node: FakeVolumeMountNode) -> TestDbResult<()> {
        let targets = FakeMountTargets::new(MountTarget {
            node_id: NodeId::from_uuid(Uuid::now_v7()),
        });
        self.run_under(OperationExecutionConfig::default(), targets, node)
            .await?;
        Ok(())
    }

    /// [`Self::run`] under the settings `config` of the dispatcher, with
    /// `targets` as the place of the sandbox. The answer is the number of
    /// attempts that the operation had spent when this run claimed it, this
    /// one counted.
    async fn run_under(
        &self,
        config: OperationExecutionConfig,
        targets: FakeMountTargets,
        node: FakeVolumeMountNode,
    ) -> TestDbResult<i32> {
        let (claim_token, operation) = self.claimed().await?;
        let attempts = operation.attempts;
        let store = Arc::new(StoredMounts {
            operations: self.operations.clone(),
            mounts: self.fixture.mounts.clone(),
        });
        let executor = VolumeMountOperationExecutor::new(
            store,
            Arc::new(targets),
            Arc::new(node),
            NODE_DEADLINE,
        );
        self.drive(config, executor, claim_token, operation).await?;
        Ok(attempts)
    }

    /// Claim the operation, as the dispatcher does, for one attempt.
    async fn claimed(&self) -> TestDbResult<(String, ClaimedPublicOperation)> {
        let mut claim = self.claim().await?;
        let operation = claim.operations.pop().expect("the mount is claimable");
        assert!(claim.operations.is_empty(), "one request, one operation");
        assert_eq!(operation.id, self.operation_id);
        self.fixture
            .mounts
            .claim_as(operation.id, &claim.claim_token);
        Ok((claim.claim_token, operation))
    }

    /// One attempt of `executor` under the driver of the dispatcher.
    async fn drive(
        &self,
        config: OperationExecutionConfig,
        executor: VolumeMountOperationExecutor,
        claim_token: String,
        operation: ClaimedPublicOperation,
    ) -> TestDbResult<()> {
        drive_claimed_execution(
            self.operations.clone(),
            claim_token.clone(),
            config,
            operation.clone(),
            OperationExecutor::Dispatcher,
            async move { executor.execute(&operation, &claim_token).await },
        )
        .await?;
        Ok(())
    }

    /// Whether the row of the operation holds no result at all.
    async fn stores_no_result(&self) -> TestDbResult<bool> {
        let none = sqlx::query_scalar::<_, bool>(sql!(
            "SELECT result_json IS NULL FROM public_operations WHERE operation_id = $1"
        ))
        .bind(self.operation_id.as_uuid())
        .fetch_one(&self.fixture.db.pool)
        .await?;
        Ok(none)
    }

    /// Make the next attempt of the operation due now, as the time of its
    /// wait does.
    async fn wait_is_over(&self) -> TestDbResult<()> {
        let due = sqlx::query(sql!(
            "UPDATE public_operations SET next_attempt_at = NOW() WHERE operation_id = $1"
        ))
        .bind(self.operation_id.as_uuid())
        .execute(&self.fixture.db.pool)
        .await?;
        assert_eq!(due.rows_affected(), 1);
        Ok(())
    }

    /// The operation and the volume, as the API shows them to the caller.
    async fn shown(&self) -> (Value, Value) {
        let operation = format!("/v1/operations/{}", self.operation_id);
        let (status, operation) = get(&self.app, KEY, &operation).await;
        assert_eq!(status, StatusCode::OK, "{operation}");
        let volume = format!("/v1/volumes/{}", self.volume_id);
        let (status, volume) = get(&self.app, KEY, &volume).await;
        assert_eq!(status, StatusCode::OK, "{volume}");
        (operation, volume)
    }

    /// The mount, as the volume shows it while it holds it.
    fn attachments(&self) -> Value {
        json!([{
            "sandbox_id": self.sandbox_id,
            "path": "/data",
            "subpath": null,
            "access": "write",
            "operation_id": self.operation_id,
        }])
    }
}

#[tokio::test]
async fn a_finished_mount_shows_in_its_operation_and_in_its_volume() -> TestDbResult<()> {
    let requested = Requested::new().await?;

    let (operation, volume) = requested.shown().await;
    assert_eq!(operation["id"], json!(requested.operation_id));
    assert_eq!(operation["kind"], "attach_volume");
    assert_eq!(operation["state"], "queued");
    assert_eq!(operation["target_type"], "sandbox");
    assert_eq!(operation["target_id"], json!(requested.sandbox_id));
    assert_eq!(operation["result"], Value::Null);
    assert_eq!(volume["state"], "attaching");
    assert_eq!(volume["latest_operation_id"], json!(requested.operation_id));
    assert_eq!(volume["attachments"], requested.attachments());
    assert_eq!(volume["failure_reason"], Value::Null);

    requested
        .run(FakeVolumeMountNode::new(FakeNodeAnswer::Succeeds))
        .await?;

    // The operation of a mount has no result: its row holds none, so every
    // reader of an operation reads it, also one that knows no mount. The
    // volume shows the path, the access and the id of the operation.
    let (operation, volume) = requested.shown().await;
    assert_eq!(operation["state"], "succeeded");
    assert_eq!(operation["result"], Value::Null);
    assert!(requested.stores_no_result().await?);
    assert_eq!(operation["terminal_error_code"], Value::Null);
    assert_eq!(operation["terminal_error"], Value::Null);
    assert_eq!(volume["state"], "attached");
    assert_eq!(volume["latest_operation_id"], json!(requested.operation_id));
    assert_eq!(volume["attachments"], requested.attachments());
    assert_eq!(volume["failure_reason"], Value::Null);
    // The operation has ended, so no claim gets it and no attempt begins.
    assert!(requested.claim().await?.operations.is_empty());
    Ok(())
}

/// An attempt that finds its mount recorded as done hands the end of the
/// operation to the driver. That end has no result either: the row holds
/// none and the operation reads as succeeded.
#[tokio::test]
async fn a_mount_that_the_store_holds_as_done_ends_its_operation_with_no_result() -> TestDbResult<()>
{
    let requested = Requested::new().await?;
    let (claim_token, operation) = requested.claimed().await?;
    let executor = |store: Arc<dyn MountStateStore>| {
        VolumeMountOperationExecutor::new(
            store,
            Arc::new(FakeMountTargets::new(MountTarget {
                node_id: NodeId::from_uuid(Uuid::now_v7()),
            })),
            Arc::new(FakeVolumeMountNode::new(FakeNodeAnswer::Succeeds)),
            NODE_DEADLINE,
        )
    };
    // The mount is recorded as done and the operation is not ended: the
    // store in memory alone ends no operation of the API.
    let mounted = executor(requested.fixture.mounts.clone())
        .execute(&operation, &claim_token)
        .await;
    assert!(matches!(mounted, OperationExecution::Ended(_)));
    let (shown, volume) = requested.shown().await;
    assert_eq!(shown["state"], "running");
    assert_eq!(volume["state"], "attached");

    let stored = Arc::new(StoredMounts {
        operations: requested.operations.clone(),
        mounts: requested.fixture.mounts.clone(),
    });
    requested
        .drive(
            OperationExecutionConfig::default(),
            executor(stored),
            claim_token,
            operation,
        )
        .await?;

    let (shown, volume) = requested.shown().await;
    assert_eq!(shown["state"], "succeeded", "{shown}");
    assert_eq!(shown["result"], Value::Null);
    assert!(requested.stores_no_result().await?);
    assert_eq!(volume["state"], "attached");
    assert_eq!(volume["attachments"], requested.attachments());
    Ok(())
}

/// A mount that waits for the store or for the place of its sandbox spends
/// none of the attempts of its operation. So the operation is not ended as
/// failed while its volume is `attaching` and holds its slot, however long
/// the wait lasts, and the attempt that the store answers finishes the mount.
#[tokio::test]
async fn a_mount_that_waits_spends_no_attempt_and_is_not_ended_while_its_volume_is_attaching()
-> TestDbResult<()> {
    let requested = Requested::new().await?;
    let mounts = &requested.fixture.mounts;
    let slot = mounts.slot(requested.fixture.org_id, requested.volume_id);
    assert!(slot.is_some());
    // One attempt is all that the operation has: a wait that spends an
    // attempt ends it.
    let config = OperationExecutionConfig {
        max_retry_attempts: 1,
        ..OperationExecutionConfig::default()
    };
    let target = MountTarget {
        node_id: NodeId::from_uuid(Uuid::now_v7()),
    };
    let node = || FakeVolumeMountNode::new(FakeNodeAnswer::Succeeds);

    for round in 0..4 {
        // The store of the mounts gives no answer in the first two rounds,
        // the place of the sandbox none in the next two.
        let targets = FakeMountTargets::new(target);
        if round < 2 {
            mounts.set_records_unavailable(true);
        } else {
            mounts.set_records_unavailable(false);
            targets.set_answer(Err(MountTargetError::Unavailable));
        }

        let attempts = requested.run_under(config, targets, node()).await?;

        assert_eq!(attempts, 1, "round {round}");
        let (operation, volume) = requested.shown().await;
        assert_eq!(operation["state"], "queued", "round {round}: {operation}");
        assert_eq!(operation["terminal_error"], Value::Null, "round {round}");
        assert_eq!(volume["state"], "attaching", "round {round}");
        assert_eq!(volume["attachments"], requested.attachments());
        assert_eq!(
            mounts.slot(requested.fixture.org_id, requested.volume_id),
            slot,
            "round {round}"
        );
        // The operation waits: no claim gets it before its time.
        assert!(requested.claim().await?.operations.is_empty());
        requested.wait_is_over().await?;
    }

    let attempts = requested
        .run_under(config, FakeMountTargets::new(target), node())
        .await?;

    assert_eq!(attempts, 1);
    let (operation, volume) = requested.shown().await;
    assert_eq!(operation["state"], "succeeded", "{operation}");
    assert_eq!(volume["state"], "attached");
    assert_eq!(volume["attachments"], requested.attachments());
    Ok(())
}

#[tokio::test]
async fn a_failed_mount_shows_its_reason_and_a_bound_volume_the_nearest_of_its_own()
-> TestDbResult<()> {
    let path_not_empty = || FakeNodeAnswer::Fails(VolumeMountNodeError::PathNotEmpty);
    // The node whose path check refuses asks for no change, so its volume is
    // free again. Every other failure comes after the node is asked.
    let refused_by_the_check = FakeVolumeMountNode::new(FakeNodeAnswer::Succeeds);
    refused_by_the_check.set_check_path_answer(path_not_empty());
    let cases = [
        (
            FakeVolumeMountNode::new(FakeNodeAnswer::fails_before_attach()),
            "device_attach_failed",
            Some("device_attach_failed"),
        ),
        (
            FakeVolumeMountNode::new(FakeNodeAnswer::fails_at_mount()),
            "mount_failed",
            Some("mount_failed"),
        ),
        (
            FakeVolumeMountNode::new(FakeNodeAnswer::NeverAnswers),
            "attach_outcome_unknown",
            Some("attach_outcome_unknown"),
        ),
        (
            FakeVolumeMountNode::new(path_not_empty()),
            "path_not_empty",
            Some("mount_failed"),
        ),
        (refused_by_the_check, "path_not_empty", None),
    ];
    for (node, reason, bound) in cases {
        let requested = Requested::new().await?;

        requested.run(node).await?;

        let (operation, volume) = requested.shown().await;
        assert_eq!(operation["state"], "failed", "{reason}");
        assert_eq!(
            operation["terminal_error_code"], "operation_failed",
            "{reason}"
        );
        assert_eq!(
            operation["terminal_error"]["failure_reason"], reason,
            "{reason}: {operation}"
        );
        assert_eq!(operation["result"], Value::Null, "{reason}");
        assert_eq!(
            volume["latest_operation_id"],
            json!(requested.operation_id),
            "{reason}"
        );
        if let Some(volume_reason) = bound {
            assert_eq!(volume["state"], "failed_bound", "{reason}");
            assert_eq!(volume["failure_reason"], volume_reason, "{reason}");
            assert_eq!(volume["attachments"], requested.attachments(), "{reason}");
        } else {
            assert_eq!(volume["state"], "available", "{reason}");
            assert_eq!(volume["failure_reason"], Value::Null, "{reason}: {volume}");
            assert_eq!(volume["attachments"], json!([]), "{reason}: {volume}");
        }
        assert!(
            requested.claim().await?.operations.is_empty(),
            "{reason}: an operation that failed is claimed again"
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_repeated_request_is_answered_from_the_record_of_its_key_in_the_operation_store()
-> TestDbResult<()> {
    let requested = Requested::new().await?;

    let (status, replayed) = requested.post("key-1", "/data").await;
    assert_eq!(status, StatusCode::ACCEPTED, "{replayed}");
    assert_eq!(replayed["operation_id"], json!(requested.operation_id));
    let (status, conflict) = requested.post("key-1", "/other").await;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
    assert_eq!(conflict["code"], "idempotency_conflict", "{conflict}");

    // Neither request stored an operation or reserved the volume again.
    assert_eq!(requested.claim().await?.operations.len(), 1);
    assert_eq!(requested.fixture.mounts.calls().reserve, 1);
    Ok(())
}

#[tokio::test]
async fn the_operation_is_stored_for_its_caller_and_another_organization_does_not_see_it()
-> TestDbResult<()> {
    let requested = Requested::new().await?;
    let org_id = requested.fixture.org_id;
    let other_org = OrgId::from_uuid(Uuid::from_u128(2));
    seed_key(&requested.fixture.db, other_org, OTHER_ORG_KEY).await?;

    let operation = format!("/v1/operations/{}", requested.operation_id);
    let (status, error) = get(&requested.app, OTHER_ORG_KEY, &operation).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{error}");

    // The scope of an owner that a federated caller asserts reads the actor
    // of the operation.
    for (subject, in_scope) in [(requested.fixture.user_id, true), (UserId::new(), false)] {
        assert_eq!(
            requested
                .operations
                .operation_in_owner_scope(org_id, Some(subject), requested.operation_id)
                .await?,
            in_scope
        );
    }
    Ok(())
}
