SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;

-- Dropping the new columns and tables would lose whatever was written to them,
-- so stop when any of them holds data. Stop also while a volume is kept: the
-- mark is in an existing column, but it holds the volume for what these tables
-- record. An image-only rollback runs no down and
-- keeps everything.
DO $$
DECLARE
    volume_count BIGINT;
    row_count BIGINT;
    kept_count BIGINT;
BEGIN
    SELECT COUNT(*) INTO volume_count
      FROM volumes
     WHERE fencing_token <> 0
        OR lifetime <> 'sandbox'
        OR volume_type <> 's3'
        OR settings <> '{}'::jsonb
        OR current_layer_id IS NOT NULL
        OR delete_requested_at IS NOT NULL
        OR deleted_at IS NOT NULL;
    SELECT (SELECT COUNT(*) FROM sandbox_mounts)
         + (SELECT COUNT(*) FROM volume_attachments)
         + (SELECT COUNT(*) FROM volume_layers)
         + (SELECT COUNT(*) FROM volume_snapshots)
      INTO row_count;
    SELECT COUNT(*) INTO kept_count FROM volumes WHERE bind_state = 'kept';
    IF volume_count > 0 OR row_count > 0 OR kept_count > 0 THEN
        RAISE EXCEPTION
            'cannot drop the volume tables while % volume(s) have a new column set and % row(s) exist in the new tables, and while % volume(s) are kept',
            volume_count, row_count, kept_count
            USING ERRCODE = 'object_in_use';
    END IF;
END;
$$;

-- volumes first, the order in which its rows and theirs are locked. Check
-- again under the locks, at READ COMMITTED, so that a write committed while
-- this waited is still refused.
LOCK TABLE volumes, sandbox_mounts, volume_attachments, volume_layers, volume_snapshots
    IN ACCESS EXCLUSIVE MODE;

DO $$
DECLARE
    volume_count BIGINT;
    row_count BIGINT;
    kept_count BIGINT;
BEGIN
    SELECT COUNT(*) INTO volume_count
      FROM volumes
     WHERE fencing_token <> 0
        OR lifetime <> 'sandbox'
        OR volume_type <> 's3'
        OR settings <> '{}'::jsonb
        OR current_layer_id IS NOT NULL
        OR delete_requested_at IS NOT NULL
        OR deleted_at IS NOT NULL;
    SELECT (SELECT COUNT(*) FROM sandbox_mounts)
         + (SELECT COUNT(*) FROM volume_attachments)
         + (SELECT COUNT(*) FROM volume_layers)
         + (SELECT COUNT(*) FROM volume_snapshots)
      INTO row_count;
    SELECT COUNT(*) INTO kept_count FROM volumes WHERE bind_state = 'kept';
    IF volume_count > 0 OR row_count > 0 OR kept_count > 0 THEN
        RAISE EXCEPTION
            'cannot drop the volume tables while % volume(s) have a new column set and % row(s) exist in the new tables, and while % volume(s) are kept',
            volume_count, row_count, kept_count
            USING ERRCODE = 'object_in_use';
    END IF;
END;
$$;

DROP TABLE volume_snapshots;
DROP TABLE volume_attachments;
DROP TABLE sandbox_mounts;

ALTER TABLE volumes
    DROP CONSTRAINT volumes_current_layer_id_fkey;

DROP TABLE volume_layers;

ALTER TABLE volumes
    DROP COLUMN deleted_at,
    DROP COLUMN delete_requested_at,
    DROP COLUMN current_layer_id,
    DROP COLUMN settings,
    DROP COLUMN volume_type,
    DROP COLUMN lifetime,
    DROP COLUMN fencing_token;
