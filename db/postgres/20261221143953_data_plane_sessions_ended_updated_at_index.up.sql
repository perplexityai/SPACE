-- no-transaction
-- squawk-disable-assume-in-transaction
-- Non-partial expression B-tree index on `data_plane_sessions` for sessions
-- eligible for retention before `expires_at`: revoked/failed sessions of any
-- kind, and closed sessions whose kind is neither `terminal` nor `process`.
-- `delete_ended_sessions` (data-plane-session-retention) scans the leading
-- non-NULL range (`< $cutoff ORDER BY ... ASC LIMIT $remaining`) instead of
-- sorting the full table.
--
-- Non-partial by design: the migration guard forbids partial indexes (see
-- db/README.md). Active sessions and closed `terminal`/`process` sessions
-- evaluate to NULL, which B-tree deduplication stores compactly as posting
-- lists while eligible `updated_at` timestamps sort at the leading end.
--
-- Because the expression references `state`, `kind`, and `updated_at`, updates
-- that write `state` or `updated_at` on `data_plane_sessions` are no longer
-- HOT.
--
-- CONCURRENTLY avoids blocking concurrent session writes during the index
-- build; IF NOT EXISTS is omitted so an aborted build leaving an INVALID index
-- is not silently recorded as applied. If a concurrent build fails, quiesce
-- space-db-migrator, confirm no session is still building on
-- public.data_plane_sessions, run this migration's down statement by hand, and
-- rerun `space-db-migrator control-plane up`.
-- squawk-ignore require-lock-timeout, require-statement-timeout, prefer-robust-stmts
CREATE INDEX CONCURRENTLY idx_data_plane_sessions_ended_updated_at
    ON public.data_plane_sessions USING btree (
        (
            CASE
                WHEN state IN ('revoked', 'failed')
                  OR (state = 'closed' AND kind NOT IN ('terminal', 'process'))
                THEN updated_at
                ELSE NULL
            END
        )
    );
