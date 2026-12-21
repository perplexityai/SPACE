SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Control-plane record of an exclusive per-sandbox migration claim enrolled
-- before suspension during a worker rollout. pplx-space-sandbox-store owns
-- this table.
--
-- Additive: creates sandbox_migration_claims and adds one nullable catalog-only
-- provenance column (snapshots.migration_claim_nonce, no default, no rewrite).
-- No sandboxes column or v1 evacuation marker changes, and no release writes
-- this table or stamps snapshots.migration_claim_nonce yet.
--
-- Exclusivity without partial indexes (partial indexes are banned repo-wide):
-- active_sandbox_id holds sandbox_id while a claim is active ('claimed',
-- 'suspending', or 'artifact_bound') and NULL once it settles ('completed' or
-- 'cancelled'). UNIQUE (active_sandbox_id) admits at most one active claim per
-- sandbox while allowing unlimited settled history rows for the same sandbox.
--
-- Non-cascading active-claim protection: active_sandbox_id references
-- sandboxes(id) with ON DELETE RESTRICT rather than ON DELETE CASCADE, so
-- deleting a sandbox row cannot silently cascade away an active claim. Once a
-- claim settles, active_sandbox_id becomes NULL so ordinary sandbox deletion
-- and tombstone retention proceed without touching settled claim history, and
-- settled rows can be pruned independently by settled_at (retaining the latest
-- settled row per live sandbox so pplx-space-sandbox-store's
-- MAX(claim_generation) + 1 allocation stays monotonic without adding a
-- counter column to sandboxes).
--
-- source_node_id, source_execution_id, bound_snapshot_id,
-- bound_local_artifact_id, destination_node_id, and destination_execution_id
-- carry no foreign keys so worker termination, execution retirement, or
-- snapshot retention neither cascade away an active claim nor are blocked by
-- settled claim history.
--
-- Claims never unlock by expiry or silent deletion: every active claim remains
-- exclusive until explicit completion or safe cancellation sets status and
-- settled_at and clears active_sandbox_id.
CREATE TABLE sandbox_migration_claims (
    claim_nonce UUID NOT NULL,
    sandbox_id UUID NOT NULL,
    claim_generation BIGINT NOT NULL,
    active_sandbox_id UUID,
    status TEXT NOT NULL,
    campaign_id TEXT NOT NULL,
    wave_id TEXT NOT NULL,
    owner_id TEXT NOT NULL,
    source_node_id UUID NOT NULL,
    source_execution_id UUID NOT NULL,
    source_execution_generation BIGINT NOT NULL,
    source_pod_uid TEXT NOT NULL,
    source_lifecycle TEXT NOT NULL,
    source_suspend_claimed_at TIMESTAMPTZ,
    bound_snapshot_id UUID,
    bound_local_artifact_id UUID,
    artifact_bound_at TIMESTAMPTZ,
    preferred_cohort_key TEXT,
    preferred_cohort_value TEXT,
    destination_node_id UUID,
    destination_execution_id UUID,
    used_fallback BOOLEAN,
    claimed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    settled_at TIMESTAMPTZ,
    CONSTRAINT sandbox_migration_claims_pkey PRIMARY KEY (claim_nonce),
    CONSTRAINT sandbox_migration_claims_active_sandbox_id_key
        UNIQUE (active_sandbox_id),
    CONSTRAINT sandbox_migration_claims_sandbox_generation_key
        UNIQUE (sandbox_id, claim_generation),
    CONSTRAINT sandbox_migration_claims_active_sandbox_id_fkey
        FOREIGN KEY (active_sandbox_id) REFERENCES sandboxes(id) ON DELETE RESTRICT,
    CONSTRAINT sandbox_migration_claims_claim_generation_check CHECK (
        claim_generation > 0
    ),
    CONSTRAINT sandbox_migration_claims_status_check CHECK (
        status IN ('claimed', 'suspending', 'artifact_bound', 'completed', 'cancelled')
    ),
    CONSTRAINT sandbox_migration_claims_active_slot_check CHECK (
        CASE
            WHEN status IN ('claimed', 'suspending', 'artifact_bound')
                THEN active_sandbox_id IS NOT DISTINCT FROM sandbox_id
                    AND settled_at IS NULL
            ELSE active_sandbox_id IS NULL
                AND settled_at IS NOT NULL
        END
    ),
    CONSTRAINT sandbox_migration_claims_campaign_id_check CHECK (
        btrim(campaign_id, E' \t\r\n') <> ''
    ),
    CONSTRAINT sandbox_migration_claims_wave_id_check CHECK (
        btrim(wave_id, E' \t\r\n') <> ''
    ),
    CONSTRAINT sandbox_migration_claims_owner_id_check CHECK (
        btrim(owner_id, E' \t\r\n') <> ''
    ),
    CONSTRAINT sandbox_migration_claims_source_execution_generation_check CHECK (
        source_execution_generation > 0
    ),
    CONSTRAINT sandbox_migration_claims_source_pod_uid_check CHECK (
        btrim(source_pod_uid, E' \t\r\n') <> ''
    ),
    CONSTRAINT sandbox_migration_claims_source_lifecycle_check CHECK (
        source_lifecycle IN ('started', 'paused')
    ),
    CONSTRAINT sandbox_migration_claims_artifact_binding_check CHECK (
        (
            (bound_snapshot_id IS NULL) = (bound_local_artifact_id IS NULL)
            AND (bound_snapshot_id IS NULL) = (artifact_bound_at IS NULL)
        )
        AND CASE
            WHEN status = 'claimed'
                THEN source_suspend_claimed_at IS NULL
                    AND bound_snapshot_id IS NULL
            WHEN status = 'suspending'
                THEN source_suspend_claimed_at IS NOT NULL
                    AND bound_snapshot_id IS NULL
            WHEN status IN ('artifact_bound', 'completed')
                THEN source_suspend_claimed_at IS NOT NULL
                    AND bound_snapshot_id IS NOT NULL
            ELSE bound_snapshot_id IS NULL
                OR source_suspend_claimed_at IS NOT NULL
        END
    ),
    CONSTRAINT sandbox_migration_claims_preferred_cohort_check CHECK (
        (preferred_cohort_key IS NULL AND preferred_cohort_value IS NULL)
        OR (
            preferred_cohort_key IS NOT NULL
            AND preferred_cohort_value IS NOT NULL
            AND btrim(preferred_cohort_key, E' \t\r\n') <> ''
            AND btrim(preferred_cohort_value, E' \t\r\n') <> ''
        )
    ),
    CONSTRAINT sandbox_migration_claims_completion_outcome_check CHECK (
        CASE
            WHEN status = 'completed'
                THEN destination_node_id IS NOT NULL
                    AND destination_execution_id IS NOT NULL
                    AND used_fallback IS NOT NULL
                    AND destination_node_id <> source_node_id
                    AND destination_execution_id <> source_execution_id
                    AND (preferred_cohort_key IS NOT NULL OR NOT used_fallback)
            ELSE destination_node_id IS NULL
                AND destination_execution_id IS NULL
                AND used_fallback IS NULL
        END
    ),
    CONSTRAINT sandbox_migration_claims_timestamps_check CHECK (
        (source_suspend_claimed_at IS NULL OR source_suspend_claimed_at >= claimed_at)
        AND (
            artifact_bound_at IS NULL
            OR (
                source_suspend_claimed_at IS NOT NULL
                AND artifact_bound_at >= source_suspend_claimed_at
            )
        )
        AND (
            settled_at IS NULL
            OR (
                settled_at >= claimed_at
                AND (
                    source_suspend_claimed_at IS NULL
                    OR settled_at >= source_suspend_claimed_at
                )
                AND (artifact_bound_at IS NULL OR settled_at >= artifact_bound_at)
            )
        )
    )
);

CREATE TRIGGER sandbox_migration_claims_set_updated_at
    BEFORE UPDATE ON sandbox_migration_claims
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- Plain composite B-tree indexes (partial indexes are banned repo-wide):
-- controller restore scans by status and claim age, campaign/wave progress
-- queries, source-node active claim lookups, and retention cleanup of settled
-- history.
CREATE INDEX sandbox_migration_claims_status_claimed_idx
    ON sandbox_migration_claims (status, claimed_at);

CREATE INDEX sandbox_migration_claims_campaign_wave_status_idx
    ON sandbox_migration_claims (campaign_id, wave_id, status);

CREATE INDEX sandbox_migration_claims_source_node_status_idx
    ON sandbox_migration_claims (source_node_id, status);

CREATE INDEX sandbox_migration_claims_settled_at_idx
    ON sandbox_migration_claims (settled_at);

COMMENT ON TABLE sandbox_migration_claims IS
    'Exclusive per-sandbox migration claims enrolled before suspension, fenced by claim_nonce and per-sandbox claim_generation, and released only by explicit completion or safe cancellation.';
COMMENT ON COLUMN sandbox_migration_claims.claim_nonce IS
    'Globally unique claim token identifying one migration claim attempt.';
COMMENT ON COLUMN sandbox_migration_claims.claim_generation IS
    'Per-sandbox fencing generation (> 0) allocated monotonically by pplx-space-sandbox-store; UNIQUE (sandbox_id, claim_generation) prevents collision or replay across retained rows while pruning retains the latest row per live sandbox.';
COMMENT ON COLUMN sandbox_migration_claims.active_sandbox_id IS
    'Equals sandbox_id while status is claimed, suspending, or artifact_bound, and NULL once completed or cancelled; unique and ON DELETE RESTRICT to sandboxes(id) so at most one active claim exists per sandbox and active claims cannot be cascaded away.';
COMMENT ON COLUMN sandbox_migration_claims.status IS
    'claimed, suspending, artifact_bound, completed, or cancelled; settled_at is set and active_sandbox_id is cleared exactly when completed or cancelled.';
COMMENT ON COLUMN sandbox_migration_claims.campaign_id IS
    'Rollout campaign identifier owning this migration claim.';
COMMENT ON COLUMN sandbox_migration_claims.wave_id IS
    'Wave identifier within campaign_id.';
COMMENT ON COLUMN sandbox_migration_claims.owner_id IS
    'Internal owner identity authorized to progress or settle this claim while user operations are fenced.';
COMMENT ON COLUMN sandbox_migration_claims.source_node_id IS
    'Source worker nodes.id where the sandbox ran at pre-drain enrollment; no foreign key so node termination never cascades or blocks.';
COMMENT ON COLUMN sandbox_migration_claims.source_execution_id IS
    'Source sandbox_k8s_executions.id pinned at pre-drain enrollment; no foreign key so execution retirement never cascades or blocks.';
COMMENT ON COLUMN sandbox_migration_claims.source_execution_generation IS
    'Exact source execution generation (> 0) pinned at pre-drain enrollment and required when binding the durable capture artifact.';
COMMENT ON COLUMN sandbox_migration_claims.source_pod_uid IS
    'Exact Kubernetes pod UID (sandbox_k8s_executions.pod_uid) pinned at pre-drain enrollment so an in-place pod replacement on the same execution generation cannot inherit this claim; no foreign key.';
COMMENT ON COLUMN sandbox_migration_claims.source_lifecycle IS
    'Sandbox lifecycle before suspension (started or paused), stored here without touching sandboxes.evacuation_restore_target.';
COMMENT ON COLUMN sandbox_migration_claims.source_suspend_claimed_at IS
    'Timestamp when migration-owned suspension started on the source execution; NULL while claimed, required for suspending, artifact_bound, and completed, optional on cancelled unless an artifact was bound.';
COMMENT ON COLUMN sandbox_migration_claims.bound_snapshot_id IS
    'Exact durable snapshots.id bound after suspension; NULL while claimed or suspending, required for artifact_bound and completed, optional on cancelled.';
COMMENT ON COLUMN sandbox_migration_claims.bound_local_artifact_id IS
    'Exact snapshots.local_artifact_id matching bound_snapshot_id; paired with bound_snapshot_id and artifact_bound_at.';
COMMENT ON COLUMN sandbox_migration_claims.artifact_bound_at IS
    'Timestamp when the exact durable capture artifact was bound to this claim.';
COMMENT ON COLUMN sandbox_migration_claims.preferred_cohort_key IS
    'Optional preferred destination cohort label/taint key; preference only, not required for scheduling. Paired with preferred_cohort_value.';
COMMENT ON COLUMN sandbox_migration_claims.preferred_cohort_value IS
    'Optional preferred destination cohort value paired with preferred_cohort_key.';
COMMENT ON COLUMN sandbox_migration_claims.destination_node_id IS
    'Actual non-source destination nodes.id where the restored sandbox landed; NULL until completed, must differ from source_node_id, no foreign key.';
COMMENT ON COLUMN sandbox_migration_claims.destination_execution_id IS
    'Actual non-source destination sandbox_k8s_executions.id created on restoration; NULL until completed, must differ from source_execution_id, no foreign key.';
COMMENT ON COLUMN sandbox_migration_claims.used_fallback IS
    'Whether restoration fell back off the preferred target cohort; NULL until completed, always FALSE when preferred_cohort_key is NULL.';
COMMENT ON COLUMN sandbox_migration_claims.settled_at IS
    'NULL while active; set on explicit completion or safe cancellation.';

-- Nullable provenance column on snapshots (catalog-only ALTER, no row rewrite,
-- no foreign key, and no index). Remains NULL for ordinary, idle, and v2-drain
-- suspends and is stamped only by migration-initiated suspend captures so
-- artifact binding rejects snapshots produced by unrelated suspend paths.
ALTER TABLE snapshots
    ADD COLUMN migration_claim_nonce UUID;

COMMENT ON COLUMN snapshots.migration_claim_nonce IS
    'NULL for ordinary, idle, and v2-drain suspends; stamped with sandbox_migration_claims.claim_nonce only by migration-initiated suspend captures.';
