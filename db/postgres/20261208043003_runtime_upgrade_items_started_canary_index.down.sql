-- no-transaction
-- squawk-disable-assume-in-transaction
-- squawk-ignore require-lock-timeout, require-statement-timeout
DROP INDEX CONCURRENTLY IF EXISTS public.idx_runtime_upgrade_items_started_canary;
