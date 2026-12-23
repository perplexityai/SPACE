SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Soonest active policy escalation expiry across all policy domains on a
-- sandbox (starting with guest_config privilege_elevation; extensible to
-- network_policy, volume policy, SSH, and run-as escalations without adding
-- another column or sweeper).
--
-- Nullable column with no default updates only the catalog without rewriting
-- existing rows, keeping mixed-version rollouts and rollbacks safe.

ALTER TABLE sandboxes
    ADD COLUMN next_policy_escalation_expires_at TIMESTAMPTZ;

COMMENT ON COLUMN sandboxes.next_policy_escalation_expires_at IS
    'Soonest UTC timestamp when any active time-bound policy escalation on this sandbox expires, or NULL when no timed escalation is active';
