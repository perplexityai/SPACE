SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;

-- Refuse while any volume is in use. A volume that is not available is
-- reserved for, or mounted in, a sandbox; without the state it would look
-- free, and could expire or be mounted a second time. A mount row exists only
-- for such a volume. An image-only rollback runs no down and keeps the
-- columns and the table. To run this down, first release every volume while
-- no release that writes the state is deployed.
DO $$
DECLARE
    bound_count BIGINT;
BEGIN
    SELECT COUNT(*) INTO bound_count FROM volumes WHERE bind_state <> 'available';
    IF bound_count > 0 THEN
        RAISE EXCEPTION
            'cannot drop the volume bind state while % volume(s) are not available; release them first, while no release that writes the state is deployed',
            bound_count
            USING ERRCODE = 'object_in_use';
    END IF;
END;
$$;

-- The store locks a volumes row before it writes that volume's mount rows.
-- Take the table locks in the same order, then check again under them, at
-- READ COMMITTED, so that a reservation committed while this waited is still
-- refused.
LOCK TABLE volumes, volume_mounts IN ACCESS EXCLUSIVE MODE;

DO $$
DECLARE
    bound_count BIGINT;
BEGIN
    SELECT COUNT(*) INTO bound_count FROM volumes WHERE bind_state <> 'available';
    IF bound_count > 0 THEN
        RAISE EXCEPTION
            'cannot drop the volume bind state while % volume(s) are not available; release them first, while no release that writes the state is deployed',
            bound_count
            USING ERRCODE = 'object_in_use';
    END IF;
END;
$$;

DROP TABLE volume_mounts;

ALTER TABLE volumes
    DROP CONSTRAINT volumes_id_bound_sandbox_id_key,
    DROP CONSTRAINT volumes_failure_reason_check,
    DROP CONSTRAINT volumes_bound_sandbox_id_check,
    DROP COLUMN failure_reason,
    DROP COLUMN latest_operation_id,
    DROP COLUMN bound_sandbox_id,
    DROP COLUMN bind_state;
