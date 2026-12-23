-- Roll back readers and writers of sandboxes.guest_capabilities before running this migration.
SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- squawk-ignore ban-drop-column
ALTER TABLE sandboxes
    DROP COLUMN IF EXISTS guest_capabilities;
