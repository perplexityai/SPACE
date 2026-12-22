SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

ALTER TABLE sandboxes
    DROP COLUMN IF EXISTS next_policy_escalation_expires_at;
