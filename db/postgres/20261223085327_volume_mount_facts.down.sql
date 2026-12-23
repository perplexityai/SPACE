SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;

-- Refuse while a volume has a node, a file system or a started operation, or
-- holds a slot. Without node_id the bytes of a volume are on a node that no
-- row names. Without filesystem_uuid and formatted_at a volume with data
-- looks as if it had no file system, and the next mount would make a new one
-- over the data. A counter that starts again at 0 is below what a node has
-- seen, so the node would refuse every later command for the volume. An
-- image-only rollback runs no down and keeps the columns and the table.
DO $$
DECLARE
    volume_count BIGINT;
    slot_count BIGINT;
BEGIN
    SELECT COUNT(*) INTO volume_count
      FROM volumes
     WHERE node_id IS NOT NULL
        OR filesystem_uuid IS NOT NULL
        OR node_asked_at IS NOT NULL
        OR formatted_at IS NOT NULL
        OR command_counter <> 0;
    SELECT COUNT(*) INTO slot_count FROM volume_device_slots;
    IF volume_count > 0 OR slot_count > 0 THEN
        RAISE EXCEPTION
            'cannot drop the volume node, file system, counter and slots while % volume(s) have a node, a file system or a started operation and % slot(s) are held',
            volume_count, slot_count
            USING ERRCODE = 'object_in_use';
    END IF;
END;
$$;

-- The store locks a volumes row before it writes that volume's slot row.
-- Take the table locks in the same order, then check again under them, at
-- READ COMMITTED, so that a write committed while this waited is still
-- refused.
LOCK TABLE volumes, volume_device_slots IN ACCESS EXCLUSIVE MODE;

DO $$
DECLARE
    volume_count BIGINT;
    slot_count BIGINT;
BEGIN
    SELECT COUNT(*) INTO volume_count
      FROM volumes
     WHERE node_id IS NOT NULL
        OR filesystem_uuid IS NOT NULL
        OR node_asked_at IS NOT NULL
        OR formatted_at IS NOT NULL
        OR command_counter <> 0;
    SELECT COUNT(*) INTO slot_count FROM volume_device_slots;
    IF volume_count > 0 OR slot_count > 0 THEN
        RAISE EXCEPTION
            'cannot drop the volume node, file system, counter and slots while % volume(s) have a node, a file system or a started operation and % slot(s) are held',
            volume_count, slot_count
            USING ERRCODE = 'object_in_use';
    END IF;
END;
$$;

DROP TABLE volume_device_slots;

ALTER TABLE volumes
    DROP COLUMN command_counter,
    DROP COLUMN formatted_at,
    DROP COLUMN node_asked_at,
    DROP COLUMN filesystem_uuid,
    DROP COLUMN node_id;
