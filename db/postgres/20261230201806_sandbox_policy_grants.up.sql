SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- A session is collectible; its spent use must not be. No cascading
-- references to sessions, sandboxes, workers or snapshots.
CREATE TABLE sandbox_policy_grants (
    org_id uuid NOT NULL,
    request_id uuid NOT NULL,
    operation_id uuid NOT NULL UNIQUE,
    session_id text NOT NULL UNIQUE,
    sandbox_id uuid NOT NULL,
    actor_id uuid NOT NULL,
    revision bigint NOT NULL,
    launch_digest bytea NOT NULL,
    specification jsonb NOT NULL,
    node_id uuid NOT NULL,
    activation_id uuid NOT NULL,
    execution_generation bigint NOT NULL,
    daemon_id text NOT NULL,
    start_by timestamptz NOT NULL,
    recover_by timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    dispatch_id uuid UNIQUE,
    node_execution_id uuid,
    spent_at timestamptz,
    revoked_at timestamptz,
    started_at timestamptz,
    outcome text CHECK (outcome IN ('exited', 'unknown')),
    admission_closed_at timestamptz,
    runtime_proof text CHECK (runtime_proof IN ('drained', 'stopped')),
    withdrawn_at timestamptz,
    receipt_reclaimed_at timestamptz,
    PRIMARY KEY (org_id, request_id),
    CHECK (start_by < recover_by AND recover_by < expires_at),
    CHECK (octet_length(launch_digest) = 32),
    CHECK ((dispatch_id IS NULL) = (spent_at IS NULL) AND (node_execution_id IS NULL) = (spent_at IS NULL)),
    CHECK (started_at IS NULL OR spent_at IS NOT NULL),
    CHECK (outcome IS NULL OR (spent_at IS NOT NULL AND (outcome <> 'exited' OR started_at IS NOT NULL))),
    CHECK (runtime_proof IS NULL OR outcome IS NOT NULL),
    CHECK (runtime_proof IS NULL OR (spent_at IS NOT NULL AND admission_closed_at IS NOT NULL)),
    CHECK (NOT (specification ? 'egress')),
    CHECK (receipt_reclaimed_at IS NULL OR (withdrawn_at IS NOT NULL AND spent_at IS NOT NULL)),
    CHECK (withdrawn_at IS NULL OR (admission_closed_at IS NOT NULL AND
        (spent_at IS NULL OR runtime_proof IS NOT NULL)))
);

CREATE INDEX sandbox_policy_grants_recovery
    ON sandbox_policy_grants (node_id, receipt_reclaimed_at, withdrawn_at, recover_by, operation_id);
-- Routing can rotate without replacing the VM. Reserve by generation, then
-- claim the physical slot in the spend write. Withdrawal releases both.
CREATE UNIQUE INDEX sandbox_policy_grants_active
    ON sandbox_policy_grants (sandbox_id, execution_generation,
        (CASE WHEN withdrawn_at IS NULL THEN TRUE END));
CREATE UNIQUE INDEX sandbox_policy_grants_vm
    ON sandbox_policy_grants (sandbox_id, node_execution_id,
        (CASE WHEN withdrawn_at IS NULL THEN TRUE END));
