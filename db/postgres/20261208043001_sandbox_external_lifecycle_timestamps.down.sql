-- Roll back the services that read and write these columns, then run this.
SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

ALTER TABLE public.sandboxes
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS last_external_stopped_at,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS last_external_activated_at;
