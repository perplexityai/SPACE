//! Postgres behaviors for the restore owner's own `restoring -> started`
//! commit (`K8sStore::complete_owned_user_restore`).
//!
//! A sibling module rather than more lines in the parent, which is already very
//! large. Driven from `k8s_store_postgres_behaviors` against the parent's
//! fixture.

use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::SandboxRecord;
use pplx_space_sandbox_store::k8s_executions::claim::insert_creating_claim;
use pplx_space_sandbox_store::k8s_executions::materialize::record_pod_metadata;
use pplx_space_sandbox_store::k8s_executions::started_recovery;

use super::*;

async fn sandbox_row(fixture: &PostgresStore, sandbox_id: SandboxId) -> TestResult<SandboxRecord> {
    Ok(pplx_space_sandbox_store::get(&fixture.pool, sandbox_id)
        .await?
        .ok_or("the sandbox row exists")?)
}

/// What stands between the owner's wake and its commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Shape {
    /// The owner's restore is live behind a running execution with a pod IP.
    Routable,
    /// A newer claim holds the row under another lease token.
    AnotherOwner,
    /// A rollback moved the row back to `suspended`.
    RolledBack,
    /// The execution is `running` with no pod IP.
    Unroutable,
}

/// The owner of a user restore commits `started` only for its own lease, on
/// a row still `restoring` with a routable execution. Once it has, the API
/// rollback that would abandon the restore finds nothing to revert.
pub(super) async fn owned_restore_completion_requires_its_lease_and_a_routable_execution(
    fixture: &PostgresStore,
) -> TestResult {
    let mut mismatches = Vec::new();
    for shape in [
        Shape::Routable,
        Shape::AnotherOwner,
        Shape::RolledBack,
        Shape::Unroutable,
    ] {
        let sandbox_id = SandboxId::new();
        insert_sandbox(&fixture.pool, sandbox_id, "suspended").await?;
        let token = user_fresh_restore_token(
            fixture
                .store
                .begin_restore_lifecycle(sandbox_id, false)
                .await?,
        );
        // The restore's execution: claimed, then its pod reports a UID and,
        // once routable, an IP, which makes it `running`. The unroutable one's
        // pod reports no IP, and a started-recovery claim then completes it to
        // `running` without one: `running` with no pod IP.
        let pod_name = K8sStore::execution_pod_name(sandbox_id, 1);
        insert_creating_claim(&fixture.pool, sandbox_id, 1, &pod_name, "space")
            .await?
            .ok_or("the generation-1 claim inserts")?;
        let pod_ip = (shape != Shape::Unroutable).then_some("10.80.0.7");
        if !record_pod_metadata(&fixture.pool, sandbox_id, 1, Some("uid-owned-g1"), pod_ip).await? {
            return Err(format!("{shape:?}: the pod metadata wrote no execution").into());
        }
        if shape == Shape::Unroutable {
            let recovered = started_recovery::claim(&fixture.pool, sandbox_id, 1, false, 60)
                .await?
                .is_some()
                && started_recovery::complete(
                    &fixture.pool,
                    sandbox_id,
                    1,
                    "running",
                    "recovering",
                )
                .await?
                    == 1;
            let execution = fixture
                .store
                .active_execution_status(sandbox_id)
                .await?
                .ok_or("the unroutable execution is active")?;
            if !recovered
                || execution.state != ActiveExecutionState::Running
                || execution.pod_ip.is_some()
            {
                return Err(format!(
                    "{shape:?}: the recovery left the execution {:?} with pod IP {:?}",
                    execution.state, execution.pod_ip
                )
                .into());
            }
        }
        match shape {
            Shape::AnotherOwner => {
                // Stands for a takeover once the owner's lease and execution
                // ownership window have expired, which a claim can't do
                // sooner.
                sqlx::query(sql!(
                    "UPDATE sandboxes SET restore_lease_token = $2 WHERE id = $1"
                ))
                .bind(sandbox_id)
                .bind(Uuid::now_v7())
                .execute(&fixture.pool)
                .await?;
            }
            Shape::RolledBack => {
                let mut tx = fixture.pool.begin().await?;
                pplx_space_sandbox_store::restore_lease::revert_restore_claim_lifecycle(
                    &mut *tx, sandbox_id,
                )
                .await?;
                tx.commit().await?;
            }
            Shape::Routable | Shape::Unroutable => {}
        }
        let lifecycle_before = sandbox_row(fixture, sandbox_id).await?.lifecycle;
        if shape == Shape::RolledBack && lifecycle_before != "suspended" {
            return Err(format!("{shape:?}: the rollback left the row {lifecycle_before}").into());
        }

        let completed = fixture
            .store
            .complete_owned_user_restore(sandbox_id, token)
            .await?;
        let reverted = fixture
            .store
            .revert_restore_claim_to_suspended(
                sandbox_id,
                Some(token),
                None,
                crate::controllers::substrate::AbandonedRestoreRetirement::Enabled,
            )
            .await?;
        let SandboxRecord {
            lifecycle,
            placement,
            ..
        } = sandbox_row(fixture, sandbox_id).await?;

        let expected_completed = shape == Shape::Routable;
        if completed != expected_completed {
            mismatches.push(format!(
                "{shape:?}: completed {completed}, expected {expected_completed}"
            ));
        }
        if expected_completed {
            if (lifecycle.as_str(), placement.as_str()) != ("started", "on_node") {
                mismatches.push(format!(
                    "{shape:?}: row is {lifecycle}/{placement} after the commit"
                ));
            }
            if reverted != RestoreClaimRevert::NotReverted {
                mismatches.push(format!(
                    "{shape:?}: a rollback after the commit reported {reverted:?}"
                ));
            }
        } else if lifecycle == "started" {
            mismatches.push(format!(
                "{shape:?}: the row moved to started from {lifecycle_before}"
            ));
        }
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
    Ok(())
}
