SET LOCAL lock_timeout = '200ms';
SET LOCAL statement_timeout = '5s';

-- Restore the foreign keys into `data_plane_sessions`. The tables are empty: a
-- later migration's down re-created them, so each check validates no rows. Re-
-- adding a key takes SHARE ROW EXCLUSIVE on both tables, which blocks their
-- writers. So take `data_plane_sessions` first, waiting at most 200ms, then the
-- re-created tables with NOWAIT, as the up does: a key another down already
-- restored can cascade into one of them. A down is not retried: if a lock times
-- out or is refused, run it again.
LOCK TABLE data_plane_sessions IN SHARE ROW EXCLUSIVE MODE;
LOCK TABLE data_plane_session_output_events IN SHARE ROW EXCLUSIVE MODE NOWAIT;
-- squawk-ignore adding-foreign-key-constraint
ALTER TABLE data_plane_session_output_events ADD CONSTRAINT data_plane_session_output_events_session_id_fkey FOREIGN KEY (session_id) REFERENCES public.data_plane_sessions(session_id) ON DELETE CASCADE;
