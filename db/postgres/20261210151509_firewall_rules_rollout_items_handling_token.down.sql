-- Roll back the services that read and write this column first, then run
-- this. Without the stamp, a redrive charges every lapsed issued lease again.
SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

ALTER TABLE public.firewall_rules_rollout_items
    -- squawk-ignore ban-drop-column
    DROP COLUMN IF EXISTS handling_token;
