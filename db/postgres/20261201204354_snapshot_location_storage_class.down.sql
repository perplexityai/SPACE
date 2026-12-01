SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

ALTER TABLE snapshot_storage_locations
    DROP COLUMN storage_class;
