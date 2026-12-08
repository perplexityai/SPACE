-- Roll back the services that read and write this column (and roll back
-- 20261208043003_runtime_upgrade_items_started_canary_index first), then run
-- this.
SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

ALTER TABLE public.runtime_upgrade_items
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS started;
