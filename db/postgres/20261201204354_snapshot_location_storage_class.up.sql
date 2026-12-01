SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Existing locations are unclassified; do not scan or backfill them.
ALTER TABLE snapshot_storage_locations
    ADD COLUMN storage_class TEXT,
    ADD CONSTRAINT snapshot_storage_locations_storage_class_check
        CHECK (storage_class IN ('hot', 'cold')) NOT VALID;
