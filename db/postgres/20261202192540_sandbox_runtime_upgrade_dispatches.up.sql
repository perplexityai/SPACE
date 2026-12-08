SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Unified control-plane record of the latest runtime upgrade dispatched for a
-- sandbox, written before the control plane sends anything that can run it
-- (pod creation on Kubernetes; UpgradeRuntime RPC on Direct). Covers both
-- activation upgrades (target_state = 'started') and stay-stopped upgrades
-- (target_state = 'stopped') across both substrates:
--
-- 1. Unsettled takeover and supersession. A worker can finish UpgradeRuntime
--    and retire a suspended sandbox's source checkpoint before the control
--    plane records the outcome, or a Kubernetes pod create can land after a
--    client timeout while the reflector is still cold. While settled_at IS
--    NULL, takeover queries node_id for (operation_id, attempt_id), settles
--    via AbandonRuntimeUpgrade when no outcome committed, and refuses to
--    restage while the worker's answer is unknown. Bumping fence_epoch on
--    abandonment lets the next decision derive a fresh operation_id from the
--    same unconsumed checkpoint_id without colliding with the abandoned
--    operation on the worker.
--
-- 2. Stay-stopped owed disk backup. A stay-stopped upgrade boots the disk on
--    node_id under target_environment_ref and stops it again, leaving the
--    durable copy stale until a fresh disk backup is enqueued. disk_backup_owed
--    records that debt until the backup is enqueued or the worker confirms the
--    upgrade rolled back or never started.
--
-- Worker-side sandbox_runtime_upgrade_outcomes rows survive local sandbox
-- eviction for their retention window and transition 'start' -> 'attach' on
-- committed activation or eviction, so no separate control-plane succeeded_at
-- or fenced_at state is needed here.
--
-- One row per sandbox, updated in place by later dispatches once the previous
-- dispatch has settled and paid any owed backup, carrying fence_epoch forward.
-- node_id and checkpoint_id carry no foreign keys so worker node removal or
-- source checkpoint retirement neither cascades away an active dispatch guard
-- nor blocks cleanup. execution_generation is NULL on Direct, where no
-- sandbox_k8s_executions row backs the attempt.
--
-- No writer exists yet: older builds ignore this table until the unified
-- dispatch store and substrate callers land behind their feature gates.
CREATE TABLE sandbox_runtime_upgrade_dispatches (
    sandbox_id UUID NOT NULL,
    operation_id UUID NOT NULL,
    attempt_id TEXT NOT NULL,
    node_id UUID NOT NULL,
    execution_generation BIGINT,
    target_state TEXT NOT NULL,
    target_environment_ref TEXT NOT NULL,
    checkpoint_id UUID,
    disk_backup_owed BOOLEAN NOT NULL DEFAULT FALSE,
    fence_epoch BIGINT NOT NULL DEFAULT 0,
    dispatched_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    settled_at TIMESTAMPTZ,
    CONSTRAINT sandbox_runtime_upgrade_dispatches_pkey PRIMARY KEY (sandbox_id),
    CONSTRAINT sandbox_runtime_upgrade_dispatches_sandbox_id_fkey
        FOREIGN KEY (sandbox_id) REFERENCES sandboxes(id) ON DELETE CASCADE,
    CONSTRAINT sandbox_runtime_upgrade_dispatches_attempt_id_check CHECK (
        octet_length(attempt_id) BETWEEN 1 AND 256
        AND attempt_id ~ '^[!-~]([ -~]*[!-~])?$'
    ),
    CONSTRAINT sandbox_runtime_upgrade_dispatches_execution_generation_check CHECK (
        execution_generation IS NULL OR execution_generation > 0
    ),
    CONSTRAINT sandbox_runtime_upgrade_dispatches_target_state_check CHECK (
        target_state IN ('started', 'stopped')
    ),
    CONSTRAINT sandbox_runtime_upgrade_dispatches_target_environment_ref_check CHECK (
        target_environment_ref ~ '^(sha256|blake3):[0-9a-f]{64}$'
    ),
    CONSTRAINT sandbox_runtime_upgrade_dispatches_fence_epoch_check CHECK (
        fence_epoch >= 0
    ),
    CONSTRAINT sandbox_runtime_upgrade_dispatches_settled_at_check CHECK (
        settled_at IS NULL OR settled_at >= dispatched_at
    )
);

-- Plain composite B-tree indexes (partial indexes are banned repo-wide):
-- per-node unsettled lookups during drain/reconciliation, and cluster-wide
-- unsettled scans ordered by dispatch time.
CREATE INDEX sandbox_runtime_upgrade_dispatches_node_settled_idx
    ON sandbox_runtime_upgrade_dispatches (node_id, settled_at);

CREATE INDEX sandbox_runtime_upgrade_dispatches_settled_dispatched_idx
    ON sandbox_runtime_upgrade_dispatches (settled_at, dispatched_at);

COMMENT ON TABLE sandbox_runtime_upgrade_dispatches IS
    'Latest runtime upgrade dispatched for a sandbox across started and stopped targets on Kubernetes and Direct, retained across settlement to carry fence_epoch.';
COMMENT ON COLUMN sandbox_runtime_upgrade_dispatches.attempt_id IS
    'Worker UpgradeRuntime attempt token (pod UID or pre-create token on Kubernetes; generated attempt token on Direct), 1..=256 printable ASCII bytes without edge spaces.';
COMMENT ON COLUMN sandbox_runtime_upgrade_dispatches.execution_generation IS
    'Backing sandbox_k8s_executions generation on Kubernetes; NULL on Direct.';
COMMENT ON COLUMN sandbox_runtime_upgrade_dispatches.checkpoint_id IS
    'Preserved source checkpoint when upgrading from suspended; NULL when upgrading from stopped.';
COMMENT ON COLUMN sandbox_runtime_upgrade_dispatches.disk_backup_owed IS
    'True while a stay-stopped upgrade still owes a fresh backup of the upgraded disk before clearing.';
COMMENT ON COLUMN sandbox_runtime_upgrade_dispatches.fence_epoch IS
    'Monotonic supersession counter bumped when takeover settles an operation via AbandonRuntimeUpgrade, mixed into the next operation_id decided from the same checkpoint.';
COMMENT ON COLUMN sandbox_runtime_upgrade_dispatches.settled_at IS
    'NULL while the dispatched upgrade is unsettled; set once the control plane has settled its outcome.';
