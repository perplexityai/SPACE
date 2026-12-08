-- Keep each operation's recorded outcome after its sandbox's row is deleted,
-- as `sandbox_runtime_upgrade_attempt_outcomes` and
-- `sandbox_runtime_upgrade_abandoned` already are. A delayed retry of an
-- upgrade that already booted the sandbox can arrive after the node evicted
-- the sandbox's row and staged it again; with the outcome gone it would stage,
-- fence or start the sandbox a second time. SQLite can't drop a foreign key in
-- place, so the table is rebuilt without the one into `sandboxes`, with the
-- same columns plus `last_seen_at`, which the retention pruner reads as it
-- does on the other two tables (NULL falls back to `recorded_at`), and
-- `detached_at`.
--
-- The release before this one deletes a sandbox's outcomes itself when it
-- deletes the sandbox's row, so it runs unchanged on this table; it never
-- names `last_seen_at` or `detached_at`, both nullable.
CREATE TABLE sandbox_runtime_upgrade_outcomes_retained (
    operation_id TEXT PRIMARY KEY,
    sandbox_id TEXT NOT NULL,
    outcome TEXT NOT NULL,
    -- What the operation asked for, so a retry that names something else
    -- under the same operation is refused, as for a live row.
    target_environment TEXT NOT NULL,
    target_state TEXT NOT NULL,
    authorization_id TEXT NOT NULL,
    failure TEXT,
    recorded_at TEXT NOT NULL,
    -- When an already-on-target upgrade into the started lifecycle claimed
    -- its activation, and how. `start`: it claimed the start of the
    -- sandbox, written before the start runs, with the node execution the
    -- sandbox had then; a retry of the operation starts it again only while
    -- that execution is still the sandbox's, so nothing has started it
    -- since. `attach`: it answered with the execution already running, or
    -- its claimed start ran, or the sandbox's row was deleted since, and no
    -- retry of the operation ever starts the sandbox. A replay of an
    -- upgraded operation never moves its sandbox either. A later outcome
    -- recorded for the operation keeps the claim.
    activation_claimed_at TEXT,
    activation_claim_kind TEXT,
    activation_claimed_execution_id TEXT,
    attempt_id TEXT,
    -- When a retry, a late call or the sandbox row's deletion last matched
    -- the row, as epoch seconds; NULL until then.
    last_seen_at TEXT,
    -- When the sandbox's row the outcome was recorded for was deleted, as
    -- epoch seconds; NULL while that row stands, and again once the operation
    -- records a new outcome. A copy staged after it isn't the one the outcome
    -- speaks for.
    detached_at TEXT
);

-- space-allow-rollback-unsafe: sandbox_runtime_upgrade_outcomes_retained: data: the copy is the whole table, renamed into its place below, so the rows the previous release writes after a rollback land in the table it reads
INSERT INTO sandbox_runtime_upgrade_outcomes_retained (
    operation_id, sandbox_id, outcome, target_environment, target_state,
    authorization_id, failure, recorded_at, activation_claimed_at,
    activation_claim_kind, activation_claimed_execution_id, attempt_id
)
SELECT operation_id, sandbox_id, outcome, target_environment, target_state,
       authorization_id, failure, recorded_at, activation_claimed_at,
       activation_claim_kind, activation_claimed_execution_id, attempt_id
  FROM sandbox_runtime_upgrade_outcomes;

-- space-allow-rollback-unsafe: sandbox_runtime_upgrade_outcomes: schema: replaced by the rebuilt table of the same name and columns, without the foreign key the previous release doesn't rely on: it deletes a sandbox's outcomes itself; it can't parse the `upgraded` outcome this release records when it deletes the row of a sandbox whose upgrade booted, where it kept no record at all, as db/README.md says
DROP TABLE sandbox_runtime_upgrade_outcomes;

-- The rebuilt table takes the name the previous release reads and writes.
ALTER TABLE sandbox_runtime_upgrade_outcomes_retained RENAME TO sandbox_runtime_upgrade_outcomes;

CREATE INDEX sandbox_runtime_upgrade_outcomes_by_sandbox
    ON sandbox_runtime_upgrade_outcomes (sandbox_id);

-- Deleting a sandbox's row now stamps its abandonments' `last_seen_at`, which
-- looks them up by sandbox.
CREATE INDEX sandbox_runtime_upgrade_abandoned_by_sandbox
    ON sandbox_runtime_upgrade_abandoned (sandbox_id);
