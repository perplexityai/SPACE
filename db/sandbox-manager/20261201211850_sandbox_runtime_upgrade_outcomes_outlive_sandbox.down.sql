-- This release records an upgrade that booted (retired or verified) as an
-- `upgraded` outcome when it deletes the sandbox's row, and that outcome is
-- what keeps a delayed retry of the operation from staging and booting the
-- sandbox again. Reverting would drop it, along with every other outcome kept
-- past its sandbox's row, and a release without this migration couldn't parse
-- it anyway. Refuse the rollback while any operation's outcome is `upgraded`:
-- the retention pruner deletes each once it's idle past the window and its
-- sandbox holds no row or local state on the node.
CREATE TEMP TABLE runtime_upgrade_upgraded_outcome_rollback_guard (count INTEGER CHECK (count = 0));
INSERT INTO runtime_upgrade_upgraded_outcome_rollback_guard
    SELECT COUNT(*) FROM sandbox_runtime_upgrade_outcomes WHERE outcome = 'upgraded';
DROP TABLE runtime_upgrade_upgraded_outcome_rollback_guard;

DROP INDEX sandbox_runtime_upgrade_abandoned_by_sandbox;

-- Rebuild the table with its foreign key into `sandboxes`. An outcome whose
-- sandbox's row is gone, or was deleted since the outcome was recorded
-- (`detached_at`), is one the previous release would have deleted with that
-- row, so it isn't carried over.
CREATE TABLE sandbox_runtime_upgrade_outcomes_cascading (
    operation_id TEXT PRIMARY KEY,
    sandbox_id TEXT NOT NULL REFERENCES sandboxes(id) ON DELETE CASCADE,
    outcome TEXT NOT NULL,
    target_environment TEXT NOT NULL,
    target_state TEXT NOT NULL,
    authorization_id TEXT NOT NULL,
    failure TEXT,
    recorded_at TEXT NOT NULL,
    activation_claimed_at TEXT,
    activation_claim_kind TEXT,
    activation_claimed_execution_id TEXT,
    attempt_id TEXT
);

INSERT INTO sandbox_runtime_upgrade_outcomes_cascading (
    operation_id, sandbox_id, outcome, target_environment, target_state,
    authorization_id, failure, recorded_at, activation_claimed_at,
    activation_claim_kind, activation_claimed_execution_id, attempt_id
)
SELECT operation_id, sandbox_id, outcome, target_environment, target_state,
       authorization_id, failure, recorded_at, activation_claimed_at,
       activation_claim_kind, activation_claimed_execution_id, attempt_id
  FROM sandbox_runtime_upgrade_outcomes AS outcome
 WHERE EXISTS (SELECT 1 FROM sandboxes WHERE sandboxes.id = outcome.sandbox_id)
   AND outcome.detached_at IS NULL;

DROP TABLE sandbox_runtime_upgrade_outcomes;
ALTER TABLE sandbox_runtime_upgrade_outcomes_cascading RENAME TO sandbox_runtime_upgrade_outcomes;

CREATE INDEX sandbox_runtime_upgrade_outcomes_by_sandbox
    ON sandbox_runtime_upgrade_outcomes (sandbox_id);
