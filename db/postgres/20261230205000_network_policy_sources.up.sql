SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

ALTER TABLE sandboxes ADD COLUMN network_policy_sources JSONB;
