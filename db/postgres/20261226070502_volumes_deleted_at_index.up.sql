-- no-transaction
-- squawk-disable-assume-in-transaction
-- B-tree index on `volumes (deleted_at, delete_requested_at, created_at)`.
-- For finding unfinished deletes and volumes by age.
--
-- CONCURRENTLY does not block writes to volumes. The migrator does not retry
-- a `-- no-transaction` migration, and a failed build can leave an INVALID
-- index with no history row. There is no IF NOT EXISTS, so a rerun fails on
-- that index instead of recording the migration as applied. To recover, make
-- sure no migrator run or index build is still going, check that
-- `_sqlx_migrations` has no row for version 20261226070502, run the down
-- statement by hand, and run `space-db-migrator control-plane up` again.
-- squawk-ignore require-lock-timeout, require-statement-timeout, prefer-robust-stmts
CREATE INDEX CONCURRENTLY volumes_deleted_at_idx
    ON public.volumes USING btree (deleted_at, delete_requested_at, created_at);
