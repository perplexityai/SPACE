-- no-transaction
-- squawk-disable-assume-in-transaction
-- B-tree index on `volume_snapshots (volume_id, deleted_at)`.
-- For finding the snapshots of a volume, and for the foreign key to volumes,
-- which Postgres checks when a volume is deleted.
--
-- CONCURRENTLY does not block writes to volume_snapshots. The migrator does not
-- retry a `-- no-transaction` migration, and a failed build can leave an INVALID
-- index with no history row. There is no IF NOT EXISTS, so a rerun fails on
-- that index instead of recording the migration as applied. To recover, make
-- sure no migrator run or index build is still going, check that
-- `_sqlx_migrations` has no row for version 20261226070503, run the down
-- statement by hand, and run `space-db-migrator control-plane up` again.
-- squawk-ignore require-lock-timeout, require-statement-timeout, prefer-robust-stmts
CREATE INDEX CONCURRENTLY volume_snapshots_volume_id_idx
    ON public.volume_snapshots USING btree (volume_id, deleted_at);
