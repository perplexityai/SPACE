SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Remove sandboxes.tenant_id. Nothing reads the column, so no
-- binary depends on it; a binary that writes it must be rolled back first.
-- squawk-ignore ban-drop-column
ALTER TABLE sandboxes DROP COLUMN tenant_id;
