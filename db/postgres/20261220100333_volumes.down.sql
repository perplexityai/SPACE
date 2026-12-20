SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;

-- Refuse while the table holds any row. Each row is a volume that a caller
-- was told exists, and dropping the table would lose them all. An image-only
-- rollback runs no down and keeps the table. To run this down, first delete
-- the volumes while no release that writes this table is deployed.
DO $$
DECLARE
    volume_count BIGINT;
BEGIN
    SELECT COUNT(*) INTO volume_count FROM volumes;
    IF volume_count > 0 THEN
        RAISE EXCEPTION
            'cannot drop volumes while % volume row(s) exist; delete them first, while no release that writes this table is deployed',
            volume_count
            USING ERRCODE = 'object_in_use';
    END IF;
END;
$$;

-- DROP TABLE removes the foreign keys' internal triggers on organizations and
-- users under ACCESS EXCLUSIVE. Take those locks before the one on volumes, so
-- that a concurrent deletion of an organization or a user, which locks its own
-- table and then checks volumes, cannot deadlock with this on lock order.
-- Check again under the locks, at READ COMMITTED, so that a volume committed
-- while this waited for them is still refused.
LOCK TABLE organizations, users, volumes IN ACCESS EXCLUSIVE MODE;

DO $$
DECLARE
    volume_count BIGINT;
BEGIN
    SELECT COUNT(*) INTO volume_count FROM volumes;
    IF volume_count > 0 THEN
        RAISE EXCEPTION
            'cannot drop volumes while % volume row(s) exist; delete them first, while no release that writes this table is deployed',
            volume_count
            USING ERRCODE = 'object_in_use';
    END IF;
END;
$$;

DROP TABLE volumes;
