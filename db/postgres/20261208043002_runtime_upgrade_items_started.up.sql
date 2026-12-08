SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Explicit per-item marker recording that a runtime-upgrade campaign item has
-- begun real upgrade work (such as recording a partial-move receipt or
-- consuming an attempt), decoupling canary candidate selection from internal
-- `last_error` text prefixes.
--
-- Every newly enrolled item begins unstarted (`FALSE`), so a `NOT NULL DEFAULT
-- FALSE` column is accurate for all new inserts — including inserts from older
-- images during a rolling deploy that omit the column — and in PostgreSQL 11+
-- changes the catalog metadata (`attmissingval`) only without scanning or
-- rewriting existing `runtime_upgrade_items` rows. Existing rows that already
-- recorded progress only in `last_error` before writers deploy read as `FALSE`
-- until updated by a new writer or migrated; transitional readers may consult
-- both while pre-deploy campaigns drain.
ALTER TABLE public.runtime_upgrade_items
    ADD COLUMN started BOOLEAN NOT NULL DEFAULT FALSE;

COMMENT ON COLUMN public.runtime_upgrade_items.started IS
    'TRUE once an item has begun real upgrade execution or recorded a partial-move receipt, so canary selection can prioritize started pending items without parsing last_error prefixes.';
