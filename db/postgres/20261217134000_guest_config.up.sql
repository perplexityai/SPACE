SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Guest configuration desired and observed state.
--
-- Templates store their default guest configuration as one JSONB document
-- (`GuestConfigV1`) so adding new guest settings requires only new struct
-- fields rather than new columns.
--
-- Sandboxes store an optional per-sandbox override document (`GuestConfigV1`),
-- a monotonic desired-state generation counter, and the node-reported apply
-- status for convergence tracking.
--
-- Every column uses a constant default or NULL so Postgres updates only the
-- catalog without rewriting existing rows. Existing binaries that name their
-- columns continue operating unchanged during mixed-version rollouts.

ALTER TABLE templates
    ADD COLUMN guest_config JSONB NOT NULL DEFAULT '{}'::jsonb;

COMMENT ON COLUMN templates.guest_config IS
    'Default declarative guest configuration (GuestConfigV1 JSON object) applied to sandboxes created from this template';

ALTER TABLE sandboxes
    ADD COLUMN guest_config_override JSONB,
    ADD COLUMN guest_config_generation BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN guest_config_applied_generation BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN guest_config_apply_state TEXT,
    ADD COLUMN guest_config_apply_error TEXT,
    ADD COLUMN guest_config_service_generation TEXT;

COMMENT ON COLUMN sandboxes.guest_config_override IS
    'Per-sandbox declarative guest configuration override (GuestConfigV1 JSON object); merged over template guest_config';
COMMENT ON COLUMN sandboxes.guest_config_generation IS
    'Monotonically increasing generation bumped on each guest configuration change for this sandbox';
COMMENT ON COLUMN sandboxes.guest_config_applied_generation IS
    'Latest guest_config_generation confirmed applied by the hosting node';
COMMENT ON COLUMN sandboxes.guest_config_apply_state IS
    'Node-reported apply state for guest_config (pending, applied, failed, not_applicable, pending_restart)';
COMMENT ON COLUMN sandboxes.guest_config_apply_error IS
    'Sanitized node-reported error message when guest_config_apply_state is failed or not_applicable';
COMMENT ON COLUMN sandboxes.guest_config_service_generation IS
    'Guest spaced service_generation for which guest_config_applied_generation was confirmed';
