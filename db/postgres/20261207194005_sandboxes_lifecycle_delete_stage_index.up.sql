-- no-transaction
-- squawk-disable-assume-in-transaction
-- The idle-delete reconciler pages through suspended sandboxes in
-- (lifecycle_changed_at, id) order, but only a sandbox whose auto-lifecycle
-- policy has a delete stage can ever become due. The second key column is
-- the same containment test the reconciler's query applies, written with the
-- same literal so the planner matches it, so the scan reads only those rows
-- in keyset order instead of every suspended sandbox. The key is false for
-- every other row, so the index holds an entry for every sandbox. An update
-- that changes auto_lifecycle_json is no longer HOT; one that changes
-- lifecycle or lifecycle_changed_at was not HOT already and now also inserts
-- an entry into this index.
--
-- CONCURRENTLY because sandboxes takes writes on every lifecycle change: a
-- plain build holds SHARE on the table and would stall them for its
-- duration. That makes this a single-statement `-- no-transaction` migration,
-- which the migrator does not retry. A failed build can leave an INVALID index
-- behind with no history row. There is no IF NOT EXISTS so that a rerun fails
-- on that index instead of skipping it and recording the migration as applied.
-- To recover, run this migration's down statement by hand and rerun; the
-- migrator's `down` would roll back the previous migration, since this one has
-- no history row.
--
-- The statement must be the file's only one, so it cannot set its own lock or
-- statement timeout and runs under the session's (see db/README.md). Building
-- concurrently takes SHARE UPDATE EXCLUSIVE, which does not block writers. It
-- waits for every transaction in the database whose snapshot is older than its
-- second scan, whatever tables that transaction reads, so a long-running one
-- can hold the build past the session's lock timeout and leave an INVALID
-- index.
-- prefer-robust-stmts asks for the IF NOT EXISTS left out above.
-- squawk-ignore require-lock-timeout, require-statement-timeout, prefer-robust-stmts
CREATE INDEX CONCURRENTLY idx_sandboxes_lifecycle_delete_stage_changed_at
    ON public.sandboxes USING btree (
        lifecycle,
        (auto_lifecycle_json @> '{"stages":[{"action":"delete"}]}'),
        lifecycle_changed_at,
        id
    );
