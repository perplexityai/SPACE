-- Roll back services that read or write these columns and drop the trigger first.
SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

ALTER TABLE public.sandboxes
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS applied_vcpu,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS applied_memory_mib,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS applied_disk_mib,
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS version;
