//! Recorded outcomes that outlive the sandbox's row.
//!
//! `sandbox_runtime_upgrade_outcomes` has no foreign key into `sandboxes`, and
//! deleting a sandbox's row leaves its outcomes in place, as it leaves its
//! attempt outcomes and abandonments. A retired upgrade's row stays in
//! `sandbox_runtime_upgrades`, where a release before this one finds it,
//! while the sandbox's row does; deleting the sandbox's row keeps it here as
//! `upgraded`. A delayed retry of an upgrade that already reached its target,
//! arriving after the node evicted the sandbox's row and staged the sandbox
//! again, finds the outcome and never stages, fences or starts the sandbox
//! again.
//! [`crate::db::runtime_upgrade_retention::RuntimeUpgradeRetentionPruner`]
//! prunes an outcome once it has been idle for the retention window and
//! neither its sandbox nor its operation holds local state.

use super::*;

db_private_outside_tests! {
    /// The sandbox `operation_id` upgraded on this node, if it did: its
    /// `retired` live row, or the `upgraded` outcome that row became when the
    /// sandbox's row was deleted.
    fn upgraded_runtime_upgrade_sandbox(
        conn: &Connection,
        operation_id: RuntimeUpgradeOperationId,
    ) -> Result<Option<String>> {
        conn.query_row(
            "SELECT sandbox_id
               FROM sandbox_runtime_upgrade_outcomes
              WHERE operation_id = ?1
                AND outcome = ?2
             UNION ALL
             SELECT sandbox_id
               FROM sandbox_runtime_upgrades
              WHERE operation_id = ?1
                AND phase = 'retired'
              LIMIT 1",
            params![
                operation_id.to_string(),
                RecordedRuntimeUpgradeOutcome::Upgraded.as_str()
            ],
            |row| row.get(0),
        )
        .optional()
    }
}

db_private_outside_tests! {
    /// Whether `operation_id` is done with `sandbox_id` on this node, so no
    /// retry of it stages the sandbox: it upgraded the sandbox, or found it on
    /// the target and claimed its activation. An already-on-target upgrade
    /// that claimed none, a stay-stopped one included, whose retry only finds
    /// the staged copy on the target again, a rollback and a refusal, whose
    /// retries start over, may still need the sandbox's copy.
    fn runtime_upgrade_settled_for_sandbox(
        conn: &Connection,
        operation_id: RuntimeUpgradeOperationId,
        sandbox_id: &str,
    ) -> Result<bool> {
        if upgraded_runtime_upgrade_sandbox(conn, operation_id)?.as_deref() == Some(sandbox_id) {
            return Ok(true);
        }
        conn.query_row(
            "SELECT EXISTS (
                 SELECT 1
                   FROM sandbox_runtime_upgrade_outcomes
                  WHERE operation_id = ?1
                    AND sandbox_id = ?2
                    AND outcome = ?3
                    AND activation_claim_kind IS NOT NULL
             )",
            params![
                operation_id.to_string(),
                sandbox_id,
                RecordedRuntimeUpgradeOutcome::AlreadyOnTarget.as_str(),
            ],
            |row| row.get(0),
        )
    }
}

/// Record that the start `sandbox_id`'s already-on-target upgrade
/// `operation_id` claimed has run: its claim becomes `attach`, so no retry of
/// the operation starts the sandbox again, whatever execution the sandbox
/// holds later. False when the operation holds no claimed start.
pub fn commit_runtime_upgrade_activation(
    conn: &Connection,
    operation_id: RuntimeUpgradeOperationId,
    sandbox_id: &str,
) -> Result<bool> {
    let changed = conn.execute(
        "UPDATE sandbox_runtime_upgrade_outcomes
            SET activation_claim_kind = 'attach',
                activation_claimed_execution_id = NULL
          WHERE operation_id = ?1
            AND sandbox_id = ?2
            AND activation_claim_kind = 'start'",
        params![operation_id.to_string(), sandbox_id],
    )?;
    Ok(changed == 1)
}

/// Keep `sandbox_id`'s runtime-upgrade records past the deletion of its row,
/// inside the deleting transaction, before its live upgrade rows are deleted:
/// a `retired` live row, or a `verified` one whose boot already ran the
/// sandbox under the target and owes only its retirement, is recorded
/// `upgraded`; a
/// claimed start becomes `attach`, since the execution it recorded can come
/// back with a staged copy of the sandbox; and every retained record of the
/// sandbox is seen now, so the retention window counts from the deletion,
/// when a delayed retry may still arrive. Each outcome is detached from the
/// copy, so one staged later isn't taken for the copy it speaks for.
pub(in crate::db) fn retain_runtime_upgrades_past_sandbox_row(
    tx: &Connection,
    sandbox_id: &str,
) -> Result<()> {
    let seen_at = now()?;
    tx.execute(
        "INSERT INTO sandbox_runtime_upgrade_outcomes (
             operation_id, sandbox_id, outcome, target_environment, target_state,
             authorization_id, failure, recorded_at, attempt_id, last_seen_at
         )
         SELECT operation_id, sandbox_id, ?2, target_environment, target_state,
                authorization_id, NULL, updated_at, attempt_id, ?3
           FROM sandbox_runtime_upgrades
          WHERE sandbox_id = ?1
            AND phase IN ('verified', 'retired')
         ON CONFLICT (operation_id) DO UPDATE
            SET outcome = excluded.outcome,
                failure = NULL,
                recorded_at = excluded.recorded_at,
                attempt_id = excluded.attempt_id,
                activation_claimed_at = NULL,
                activation_claim_kind = NULL,
                activation_claimed_execution_id = NULL
          WHERE sandbox_id = excluded.sandbox_id",
        params![
            sandbox_id,
            RecordedRuntimeUpgradeOutcome::Upgraded.as_str(),
            seen_at,
        ],
    )?;
    tx.execute(
        "UPDATE sandbox_runtime_upgrade_outcomes
            SET activation_claim_kind = 'attach',
                activation_claimed_execution_id = NULL
          WHERE sandbox_id = ?1
            AND activation_claim_kind = 'start'",
        params![sandbox_id],
    )?;
    tx.execute(
        "UPDATE sandbox_runtime_upgrade_outcomes
            SET detached_at = ?2
          WHERE sandbox_id = ?1
            AND detached_at IS NULL",
        params![sandbox_id, seen_at],
    )?;
    // Monotonic, as every other sighting is: a clock that stepped back since a
    // retry matched a record never shortens its window.
    let seen_secs: i64 = seen_at
        .parse()
        .map_err(crate::db::Error::to_sql_conversion)?;
    for statement in [
        concat!(
            "UPDATE sandbox_runtime_upgrade_outcomes SET last_seen_at = ?2
              WHERE sandbox_id = ?1 AND ",
            crate::db::runtime_upgrade_retention::stale_last_seen_sql!("last_seen_at", "?3"),
        ),
        concat!(
            "UPDATE sandbox_runtime_upgrade_attempt_outcomes SET last_seen_at = ?2
              WHERE sandbox_id = ?1 AND ",
            crate::db::runtime_upgrade_retention::stale_last_seen_sql!("last_seen_at", "?3"),
        ),
        concat!(
            "UPDATE sandbox_runtime_upgrade_abandoned SET last_seen_at = ?2
              WHERE sandbox_id = ?1 AND ",
            crate::db::runtime_upgrade_retention::stale_last_seen_sql!("last_seen_at", "?3"),
        ),
    ] {
        tx.execute(statement, params![sandbox_id, seen_at, seen_secs])?;
    }
    Ok(())
}

db_private_outside_tests! {
    /// Whether `operation_id`'s recorded outcome was kept from before its
    /// sandbox's row was deleted, so it doesn't speak for a copy staged since.
    /// A new outcome of the operation clears it.
    fn runtime_upgrade_outcome_detached(
        conn: &Connection,
        operation_id: RuntimeUpgradeOperationId,
    ) -> Result<bool> {
        conn.query_row(
            "SELECT EXISTS (
                 SELECT 1
                   FROM sandbox_runtime_upgrade_outcomes
                  WHERE operation_id = ?1
                    AND detached_at IS NOT NULL
             )",
            params![operation_id.to_string()],
            |row| row.get(0),
        )
    }
}
