SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- The position is advisory: without it the scan starts its walk over from the
-- beginning.
DROP TABLE idle_delete_scan_cursors;
