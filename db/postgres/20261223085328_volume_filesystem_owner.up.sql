SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- The user and the group that own the root of the file system of a volume.
-- A mount reads them from its node before the file system is made, and the
-- command that makes the file system carries them. The store writes them in
-- the transaction that marks that a node is asked, so a repeat of that
-- command, also after a crash, carries the pair of the first one.
-- pplx-space-volume-store owns the table. Additive: no release reads or
-- writes the new columns yet. The store writes them under the lock of the
-- volumes row.
--
-- BIGINT: a uid and a gid take every value of 32 bits without a sign, which
-- INTEGER does not hold. The range is the application's.
--
-- The one CHECK relates columns of the row and lists no state word:
-- - the uid and the gid are both set or both NULL;
-- - a volume that is bound to no sandbox and has no file system has
--   neither. Nothing was made for such a volume, so its next mount reads
--   the pair from its node again.
-- A volume with a file system keeps the pair while it is bound to no
-- sandbox: the pair is a fact of that file system.
--
-- Every existing row has neither, so it satisfies the CHECK. NOT VALID
-- enforces it for every later write without a scan of the existing rows
-- under the ACCESS EXCLUSIVE lock.
ALTER TABLE volumes
    ADD COLUMN owner_uid BIGINT,
    ADD COLUMN owner_gid BIGINT,
    ADD CONSTRAINT volumes_owner_check CHECK (
        (owner_uid IS NULL) = (owner_gid IS NULL)
        AND (owner_uid IS NULL OR bound_sandbox_id IS NOT NULL OR formatted_at IS NOT NULL)
    ) NOT VALID;

COMMENT ON COLUMN volumes.owner_uid IS
    'The uid that owns the root of the file system of the volume; NULL while none was read from a node';
COMMENT ON COLUMN volumes.owner_gid IS
    'The gid that owns the root of the file system of the volume; set and NULL together with owner_uid';
