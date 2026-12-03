//! Postgres behaviors for rolling a failed fresh restore claim back to
//! `suspended` (`K8sStore::revert_restore_claim_to_suspended`).
//!
//! A sibling module rather than more lines in the parent, which is already very
//! large. Driven from `k8s_store_postgres_behaviors` against the parent's
//! fixture.

use pplx_space_accounts::NodeId;
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId};
use pplx_space_sandbox_store::action_stamp::{ActionStamp, StartSubstrate};
use pplx_space_snapshot_model::LocalArtifactId;

use super::node_registration_tests::insert_node_row;
use super::stopped_restore_selector_tests::set_artifact_pin;
use super::*;

/// Which execution row the sandbox carries when the revert runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Execution {
    /// The restore claim created it and its pod materialized (UID recorded,
    /// placed on a node), then the restore failed before dispatch.
    CreatedByClaim,
    /// It was already active when the claim reused it, so this restore didn't
    /// create it.
    PredatesClaim,
    /// The claim failed before any execution existed.
    Absent,
}

/// The activation attempt the rollback names as its claim's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClaimAttempt {
    /// The claim failed before it was assigned one.
    Unassigned,
    /// The attempt the execution carries.
    Assigned,
    /// The claim's own attempt, after a redrive took the execution's fence
    /// over (`claim_attempt_with_published_route`): the execution carries
    /// the redrive's attempt and still names this claim's as its route.
    Superseded,
    /// The redrive's attempt, after it took the execution's fence over
    /// (`claim_attempt_with_published_route`): the execution carries it and
    /// still names the first claim's attempt as its route.
    Redrive,
}

struct Case {
    name: &'static str,
    marker: bool,
    /// A ready, stored pre-restore snapshot (of the marker's artifact on a
    /// marker row), which is what proves restore selection stays durable.
    durable_source: bool,
    execution: Execution,
    /// The row left `restoring` for `started` before the rollback ran (a start's post-action stamp).
    converged_to_started: bool,
    /// Revert with the claim's lease token, or tokenless as an evacuation
    /// claim does.
    with_token: bool,
    attempt: ClaimAttempt,
    expected: Expected,
}

/// What the revert should report; the retired pod's name is per sandbox.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Expected {
    ExecutionRetired,
    LifecycleOnly,
    ExecutionLeftActive,
    NotReverted,
}

#[derive(Debug, PartialEq, Eq)]
struct RevertedRow {
    lifecycle: String,
    placement: String,
    active_node_id: Option<NodeId>,
    target_node_id: Option<NodeId>,
    current_local_artifact_id: Option<LocalArtifactId>,
    execution_active: Option<bool>,
    execution_state: Option<String>,
}

async fn reverted_row(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<RevertedRow> {
    let sandbox = pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or("the reverted sandbox row exists")?;
    let execution = pplx_space_sandbox_store::debug_reads::executions(pool, sandbox_id)
        .await?
        .into_iter()
        .next();
    Ok(RevertedRow {
        lifecycle: sandbox.lifecycle,
        placement: sandbox.placement,
        active_node_id: sandbox.active_node_id,
        target_node_id: sandbox.target_node_id,
        current_local_artifact_id: sandbox.current_local_artifact_id,
        execution_active: execution.as_ref().map(|execution| execution.active),
        execution_state: execution.map(|execution| execution.state),
    })
}

const PRE_RESTORE_URI: &str = "s3://bucket/pre-restore?region=us-east-1";

fn execution_pod_name(sandbox_id: SandboxId) -> String {
    format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple())
}

/// Record the pod's node as the row's placement, as pod placement does once
/// the pod binds.
async fn place_on_node(pool: &PgPool, sandbox_id: SandboxId, node_id: NodeId) -> TestResult {
    let mut tx = pool.begin().await?;
    pplx_space_sandbox_store::wake::record_pod_node_placement(&mut *tx, sandbox_id, node_id)
        .await?;
    tx.commit().await?;
    Ok(())
}

/// Leave the `suspended` row unplaced with `node_id` as its wake source
/// (`target_node_id`), as an activation on that node rolled back to
/// `suspended` leaves it: placed there, then converged off it.
async fn keep_wake_source(pool: &PgPool, sandbox_id: SandboxId, node_id: NodeId) -> TestResult {
    place_on_node(pool, sandbox_id, node_id).await?;
    let mut tx = pool.begin().await?;
    let converged = pplx_space_sandbox_store::quarantine::converge_activation_rollback(
        &mut *tx,
        node_id,
        sandbox_id,
        SandboxTransitionTargetState::Suspended,
        true,
    )
    .await?;
    tx.commit().await?;
    if !converged {
        return Err(format!("{sandbox_id}: the rollback left its node").into());
    }
    Ok(())
}

/// When the generation-1 execution was last written, relative to the
/// restore claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExecutionAge {
    /// Created after the claim and written just now: the claim's own.
    Fresh,
    /// Created just before the claim, then backdated so it was last written
    /// an hour ago and doesn't block the claim itself, as a recently updated
    /// active execution would. Its `created_at` stays at when this ran, still
    /// before the claim's lifecycle change: a shape no writer leaves, since
    /// each stamps `updated_at` at or after `created_at`.
    IdleForAnHour,
}

/// Create the generation-1 execution the way a restore claim's activation
/// does: the `creating` claim, its activation attempt's fence toward
/// `started`, then the pod UID, which moves it to `created`. Its
/// `created_at` is when this runs, so an execution created before the claim
/// predates the claim's lifecycle change.
async fn insert_execution(
    pool: &PgPool,
    sandbox_id: SandboxId,
    age: ExecutionAge,
    activation_attempt_id: SandboxActivationAttemptId,
) -> TestResult {
    let pod_name = execution_pod_name(sandbox_id);
    pplx_space_sandbox_store::k8s_executions::claim::insert_creating_claim(
        pool, sandbox_id, 1, &pod_name, "space",
    )
    .await?
    .ok_or("the generation-1 claim inserts")?;
    let mut fence = pool.begin().await?;
    let claimed =
        pplx_space_sandbox_store::k8s_executions::activation_fence::claim_attempt_initializing_route(
            &mut *fence,
            sandbox_id,
            1,
            activation_attempt_id,
            SandboxTransitionTargetState::Started.as_str(),
            crate::controllers::substrate::kubernetes::ACTIVATION_ATTEMPT_LEASE_TTL_SECS,
        )
        .await?;
    fence.commit().await?;
    if claimed != Some(activation_attempt_id.as_uuid()) {
        return Err("the activation attempt did not claim the execution's fence".into());
    }
    if !pplx_space_sandbox_store::k8s_executions::materialize::record_pod_metadata(
        pool,
        sandbox_id,
        1,
        Some("uid-revert-g1"),
        None,
    )
    .await?
    {
        return Err("the pod UID wrote no execution".into());
    }
    if age == ExecutionAge::IdleForAnHour {
        pplx_space_sandbox_test_fixtures::aged::executions_idle_for_an_hour(pool, sandbox_id)
            .await?;
    }
    Ok(())
}

/// A failed fresh restore claim's rollback records the abandonment on the
/// execution the claim created, retiring it as `replaced` with the row's
/// placement, while keeping the wake source (`target_node_id`, the artifact
/// marker). It retires nothing it can't prove disposable: an execution the
/// claim didn't create, or one whose sandbox has no proven durable restore
/// source, stays active; and a row that left `restoring` isn't touched.
pub(super) async fn failed_restore_revert_retires_only_its_own_proven_execution(
    fixture: &PostgresStore,
) -> TestResult {
    let cases = [
        Case {
            name: "claimed execution, durable markerless source",
            marker: false,
            durable_source: true,
            execution: Execution::CreatedByClaim,
            converged_to_started: false,
            with_token: true,
            attempt: ClaimAttempt::Unassigned,
            expected: Expected::ExecutionRetired,
        },
        Case {
            name: "claimed execution, durable marker source",
            marker: true,
            durable_source: true,
            execution: Execution::CreatedByClaim,
            converged_to_started: false,
            with_token: true,
            attempt: ClaimAttempt::Assigned,
            expected: Expected::ExecutionRetired,
        },
        Case {
            name: "claimed execution, tokenless claim with its attempt",
            marker: false,
            durable_source: true,
            execution: Execution::CreatedByClaim,
            converged_to_started: false,
            with_token: false,
            attempt: ClaimAttempt::Assigned,
            expected: Expected::ExecutionRetired,
        },
        Case {
            name: "claimed execution, tokenless claim with no attempt",
            marker: false,
            durable_source: true,
            execution: Execution::CreatedByClaim,
            converged_to_started: false,
            with_token: false,
            attempt: ClaimAttempt::Unassigned,
            expected: Expected::ExecutionLeftActive,
        },
        Case {
            name: "execution taken over by a tokenless redrive",
            marker: false,
            durable_source: true,
            execution: Execution::CreatedByClaim,
            converged_to_started: false,
            with_token: false,
            attempt: ClaimAttempt::Superseded,
            expected: Expected::ExecutionLeftActive,
        },
        Case {
            name: "tokenless redrive reverting with its own attempt",
            marker: false,
            durable_source: true,
            execution: Execution::CreatedByClaim,
            converged_to_started: false,
            with_token: false,
            attempt: ClaimAttempt::Redrive,
            expected: Expected::ExecutionRetired,
        },
        Case {
            name: "claimed execution, no durable source",
            marker: false,
            durable_source: false,
            execution: Execution::CreatedByClaim,
            converged_to_started: false,
            with_token: true,
            attempt: ClaimAttempt::Unassigned,
            expected: Expected::ExecutionLeftActive,
        },
        Case {
            name: "execution predates the claim",
            marker: false,
            durable_source: true,
            execution: Execution::PredatesClaim,
            converged_to_started: false,
            with_token: true,
            attempt: ClaimAttempt::Unassigned,
            expected: Expected::ExecutionLeftActive,
        },
        Case {
            name: "no execution, durable source",
            marker: false,
            durable_source: true,
            execution: Execution::Absent,
            converged_to_started: false,
            with_token: true,
            attempt: ClaimAttempt::Unassigned,
            expected: Expected::LifecycleOnly,
        },
        Case {
            name: "row converged to started first",
            marker: false,
            durable_source: true,
            execution: Execution::CreatedByClaim,
            converged_to_started: true,
            with_token: false,
            attempt: ClaimAttempt::Assigned,
            expected: Expected::NotReverted,
        },
    ];

    let mut mismatches = Vec::new();
    for case in cases {
        let sandbox_id = SandboxId::new();
        let node_id = NodeId::new();
        insert_sandbox(&fixture.pool, sandbox_id, "suspended").await?;
        insert_node_row(
            &fixture.pool,
            node_id,
            "10.0.0.11",
            SubstrateKind::Kubernetes,
            "ready",
        )
        .await?;
        let execution_attempt = SandboxActivationAttemptId::new();
        let redrive_attempt = SandboxActivationAttemptId::new();
        let claim_attempt = match case.attempt {
            ClaimAttempt::Unassigned => None,
            ClaimAttempt::Assigned | ClaimAttempt::Superseded => Some((execution_attempt, 1)),
            ClaimAttempt::Redrive => Some((redrive_attempt, 1)),
        };
        let marker = case.marker.then(LocalArtifactId::new);
        keep_wake_source(&fixture.pool, sandbox_id, node_id).await?;
        if let Some(marker) = marker {
            set_artifact_pin(
                &fixture.pool,
                sandbox_id,
                Some((marker, ArtifactKind::Full)),
            )
            .await?;
        }
        if case.durable_source {
            insert_ready_full_snapshot_relative_to_lifecycle(
                &fixture.pool,
                sandbox_id,
                PRE_RESTORE_URI,
                -1,
                marker,
            )
            .await?;
        }
        if case.execution == Execution::PredatesClaim {
            insert_execution(
                &fixture.pool,
                sandbox_id,
                ExecutionAge::IdleForAnHour,
                execution_attempt,
            )
            .await?;
        }

        let token = user_fresh_restore_token(
            fixture
                .store
                .begin_restore_lifecycle(sandbox_id, false)
                .await?,
        );

        if case.execution == Execution::CreatedByClaim {
            insert_execution(
                &fixture.pool,
                sandbox_id,
                ExecutionAge::Fresh,
                execution_attempt,
            )
            .await?;
            if matches!(
                case.attempt,
                ClaimAttempt::Superseded | ClaimAttempt::Redrive
            ) {
                // A redrive took the execution's fence over: it keeps the first
                // claim's route and carries the redrive's attempt.
                let mut takeover = fixture.pool.begin().await?;
                let taken = pplx_space_sandbox_store::k8s_executions::activation_fence::claim_attempt_with_published_route(
                    &mut *takeover,
                    sandbox_id,
                    1,
                    redrive_attempt,
                    SandboxTransitionTargetState::Started.as_str(),
                    crate::controllers::substrate::kubernetes::ACTIVATION_ATTEMPT_LEASE_TTL_SECS,
                )
                .await?;
                takeover.commit().await?;
                if taken != Some(redrive_attempt.as_uuid()) {
                    return Err(format!("{}: the redrive took no execution over", case.name).into());
                }
            }
        }
        // The pod bound, so the row reads as placed on that node, as of now:
        // after the pre-restore snapshot was taken.
        place_on_node(&fixture.pool, sandbox_id, node_id).await?;
        if case.converged_to_started
            && !pplx_space_sandbox_store::action_stamp::stamp_action_lifecycle(
                &fixture.pool,
                sandbox_id,
                ActionStamp::Start(StartSubstrate::ClaimsRestoring),
            )
            .await?
        {
            return Err(format!("{}: the start stamp must move the row", case.name).into());
        }
        let before = reverted_row(&fixture.pool, sandbox_id).await?;

        let outcome = fixture
            .store
            .revert_restore_claim_to_suspended(
                sandbox_id,
                case.with_token.then_some(token),
                claim_attempt,
                crate::controllers::substrate::AbandonedRestoreRetirement::Enabled,
            )
            .await?;

        let (expected_outcome, expected_row) = match case.expected {
            Expected::ExecutionRetired => (
                RestoreClaimRevert::ExecutionRetired {
                    pod_name: execution_pod_name(sandbox_id),
                },
                RevertedRow {
                    lifecycle: "suspended".to_string(),
                    placement: "unplaced".to_string(),
                    active_node_id: None,
                    execution_active: Some(false),
                    execution_state: Some("replaced".to_string()),
                    ..before
                },
            ),
            Expected::LifecycleOnly => (
                RestoreClaimRevert::LifecycleOnly,
                RevertedRow {
                    lifecycle: "suspended".to_string(),
                    ..before
                },
            ),
            Expected::ExecutionLeftActive => (
                RestoreClaimRevert::ExecutionLeftActive,
                RevertedRow {
                    lifecycle: "suspended".to_string(),
                    ..before
                },
            ),
            Expected::NotReverted => (RestoreClaimRevert::NotReverted, before),
        };
        // The expected rows keep `before`'s wake source: `target_node_id`
        // and the artifact marker.
        let actual = reverted_row(&fixture.pool, sandbox_id).await?;
        // A reverted row with a durable source still restores from it,
        // although the bind moved its placement past that snapshot.
        let selected = if case.expected == Expected::NotReverted {
            None
        } else {
            let sandbox = crate::controllers::sandbox::fetch_sandbox(&fixture.pool, sandbox_id)
                .await?
                .expect("sandbox row exists");
            fixture
                .store
                .selected_suspend_restore_storage_uri(
                    &sandbox,
                    RestoreSnapshotChoice::SourceNodeOrFresh,
                )
                .await?
        };
        // A reverted, proven row whose active execution is gone has its
        // placement clock cleared, so it selects its durable source. One that
        // keeps an execution the claim didn't create keeps the clock: nothing
        // proves that execution's pod holds no state of its own.
        let clock_cleared = case.durable_source
            && (case.expected == Expected::ExecutionRetired
                || (case.expected == Expected::LifecycleOnly
                    && case.execution == Execution::Absent));
        let expected_selected = clock_cleared.then_some(PRE_RESTORE_URI);
        // ...and is durably restorable at once, which is what lets a fenced
        // release of the abandoned pod's runtime go ahead.
        let durable =
            pplx_space_sandbox_store::durably_restorable(&fixture.pool, sandbox_id).await?;
        if outcome != expected_outcome
            || actual != expected_row
            || selected.as_deref() != expected_selected
            || durable != clock_cleared
        {
            mismatches.push(format!(
                "{}: {outcome:?}, {actual:?}, selected {selected:?}, durable {durable}",
                case.name
            ));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

/// With abandoned-restore retirement disabled (the default until every
/// routing replica refuses to route to a `restoring` sandbox), a failed
/// fresh restore claim's rollback moves only the lifecycle, even with a
/// proven source: the execution the claim created stays active and the row
/// stays placed with its placement clock, so its pod isn't deleted under a
/// request an older replica may have routed to it.
pub(super) async fn without_retirement_a_failed_restore_revert_moves_only_the_lifecycle(
    fixture: &PostgresStore,
) -> TestResult {
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    insert_sandbox(&fixture.pool, sandbox_id, "suspended").await?;
    insert_node_row(
        &fixture.pool,
        node_id,
        "10.0.0.12",
        SubstrateKind::Kubernetes,
        "ready",
    )
    .await?;
    keep_wake_source(&fixture.pool, sandbox_id, node_id).await?;
    insert_ready_full_snapshot_relative_to_lifecycle(
        &fixture.pool,
        sandbox_id,
        PRE_RESTORE_URI,
        -1,
        None,
    )
    .await?;
    let token = user_fresh_restore_token(
        fixture
            .store
            .begin_restore_lifecycle(sandbox_id, false)
            .await?,
    );
    insert_execution(
        &fixture.pool,
        sandbox_id,
        ExecutionAge::Fresh,
        SandboxActivationAttemptId::new(),
    )
    .await?;
    place_on_node(&fixture.pool, sandbox_id, node_id).await?;
    let before = reverted_row(&fixture.pool, sandbox_id).await?;
    let clock = || async {
        TestResult::Ok(
            pplx_space_sandbox_store::debug_reads::record(&fixture.pool, sandbox_id)
                .await?
                .ok_or("the sandbox row exists")?
                .placement_changed_at,
        )
    };
    let clock_before = clock().await?;

    let outcome = fixture
        .store
        .revert_restore_claim_to_suspended(
            sandbox_id,
            Some(token),
            None,
            crate::controllers::substrate::AbandonedRestoreRetirement::Disabled,
        )
        .await?;

    assert_eq!(outcome, RestoreClaimRevert::ExecutionLeftActive);
    assert_eq!(
        reverted_row(&fixture.pool, sandbox_id).await?,
        RevertedRow {
            lifecycle: "suspended".to_string(),
            ..before
        }
    );
    assert_eq!(clock().await?, clock_before);
    Ok(())
}
