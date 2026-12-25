SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;

-- Refuse while a volume has an owner of its file system. A volume whose
-- file system is asked for and not yet made needs the pair for the repeat of
-- the command that makes it: without the pair the repeat would have no
-- owner to make it for. A volume with a file system needs the pair so that
-- a later mount is compared with it. An image-only rollback runs no down
-- and keeps the columns.
DO $$
DECLARE
    volume_count BIGINT;
BEGIN
    SELECT COUNT(*) INTO volume_count
      FROM volumes
     WHERE owner_uid IS NOT NULL
        OR owner_gid IS NOT NULL;
    IF volume_count > 0 THEN
        RAISE EXCEPTION
            'cannot drop the owner of the file system while % volume(s) have one',
            volume_count
            USING ERRCODE = 'object_in_use';
    END IF;
END;
$$;

-- The store writes the pair under the lock of the volumes row. Take the
-- table lock, then check again under it, at READ COMMITTED, so that a pair
-- committed while this waited is still refused.
LOCK TABLE volumes IN ACCESS EXCLUSIVE MODE;

DO $$
DECLARE
    volume_count BIGINT;
BEGIN
    SELECT COUNT(*) INTO volume_count
      FROM volumes
     WHERE owner_uid IS NOT NULL
        OR owner_gid IS NOT NULL;
    IF volume_count > 0 THEN
        RAISE EXCEPTION
            'cannot drop the owner of the file system while % volume(s) have one',
            volume_count
            USING ERRCODE = 'object_in_use';
    END IF;
END;
$$;

ALTER TABLE volumes
    DROP CONSTRAINT volumes_owner_check,
    DROP COLUMN owner_gid,
    DROP COLUMN owner_uid;
