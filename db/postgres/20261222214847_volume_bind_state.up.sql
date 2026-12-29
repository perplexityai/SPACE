SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Whether a volume is in use, by which sandbox, and where it is mounted.
-- pplx-space-volume-store owns both tables. Additive: no release reads or
-- writes the new columns or the new table yet, and a release that does not
-- know them inserts volumes that are available.
--
-- The state and the sandbox are on the volumes row because every change of
-- them, and every change of a volume's mounts, first locks that row: a reader
-- that holds the row lock sees the one current state.
--
-- The database does not list the state words: the store's Rust type holds the
-- set, so a later state needs no migration. To the database a volume is
-- 'available' or it is not. The two CHECK constraints each relate two
-- columns of the row.
--
-- A new row and every existing row are 'available' with no sandbox and no
-- failure reason, so they satisfy both. NOT VALID enforces them for every
-- later write without a scan of the existing rows under the ACCESS EXCLUSIVE
-- lock.
ALTER TABLE volumes
    ADD COLUMN bind_state TEXT NOT NULL DEFAULT 'available',
    ADD COLUMN bound_sandbox_id UUID,
    ADD COLUMN latest_operation_id UUID,
    ADD COLUMN failure_reason TEXT,
    ADD CONSTRAINT volumes_bound_sandbox_id_check CHECK (
        (bound_sandbox_id IS NULL) = (bind_state = 'available')
    ) NOT VALID,
    ADD CONSTRAINT volumes_failure_reason_check CHECK (
        (failure_reason IS NOT NULL) = (bind_state = 'failed_bound')
    ) NOT VALID;

-- Lets volume_mounts reference a volume together with the sandbox it is bound
-- to. The id alone is already unique, so no row can fail this constraint.
-- The table has one row per volume, this transaction already holds ACCESS
-- EXCLUSIVE on it from the ALTER above, so the index build adds no lock and
-- finishes within the statement timeout. A concurrent build would need a
-- separate non-transactional migration, which the migrator doesn't retry on
-- lock contention and which can leave an invalid index behind.
--
-- Squawk reports two rules here, each for a node of its own, and applies an
-- ignore line only to the node directly below it. So the statement breaks
-- after ADD, and each line has its reason above it.
ALTER TABLE volumes
    -- A UNIQUE constraint has no NOT VALID form, and no existing row can fail this one.
    -- squawk-ignore constraint-missing-not-valid
    ADD
        -- The build runs under the lock that this transaction already holds, on one row per volume.
        -- squawk-ignore disallowed-unique-constraint
        CONSTRAINT volumes_id_bound_sandbox_id_key UNIQUE (id, bound_sandbox_id);

COMMENT ON COLUMN volumes.bind_state IS
    'available, or a word for a volume in use; the application keeps the set of words; only an available volume expires or can be deleted';
COMMENT ON COLUMN volumes.bound_sandbox_id IS
    'The sandbox that the volume is reserved for or mounted in; NULL if and only if bind_state is available';
COMMENT ON COLUMN volumes.latest_operation_id IS
    'The operation that last reserved the volume for a mount; NULL until the first one';
COMMENT ON COLUMN volumes.failure_reason IS
    'Why the last attach failed; set if and only if bind_state is failed_bound';

-- One row for each path at which a volume is mounted in its sandbox, from the
-- time the mount is reserved until the volume is released.
--
-- Each row names the sandbox, and the second foreign key makes that sandbox
-- the one its volume is bound to: a row for another sandbox, and a change of
-- the bound sandbox while rows exist, are refused. A sandbox has at most one
-- mount at a path, whichever volume it is of.
--
-- The foreign keys have no ON DELETE action, so a volume with a mount row
-- cannot be deleted. There is no foreign key to sandboxes: what happens to a
-- volume when its sandbox is deleted is the application's decision.
CREATE TABLE volume_mounts (
    volume_id UUID NOT NULL,
    org_id UUID NOT NULL,
    sandbox_id UUID NOT NULL,
    path TEXT NOT NULL,
    subpath TEXT,
    access TEXT NOT NULL,
    operation_id UUID NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT volume_mounts_pkey PRIMARY KEY (volume_id, path),
    CONSTRAINT volume_mounts_sandbox_id_path_key UNIQUE (sandbox_id, path),
    CONSTRAINT volume_mounts_volume_id_org_id_fkey
        FOREIGN KEY (volume_id, org_id) REFERENCES volumes (id, org_id),
    CONSTRAINT volume_mounts_volume_id_sandbox_id_fkey
        FOREIGN KEY (volume_id, sandbox_id) REFERENCES volumes (id, bound_sandbox_id)
);

COMMENT ON TABLE volume_mounts IS
    'Paths at which volumes are mounted in sandboxes; one row per volume and path';
COMMENT ON COLUMN volume_mounts.sandbox_id IS
    'The sandbox of the mount; always the bound_sandbox_id of the volume';
COMMENT ON COLUMN volume_mounts.path IS
    'Absolute path in the sandbox at which the volume, or its subpath, is mounted';
COMMENT ON COLUMN volume_mounts.subpath IS
    'Directory inside the volume that is mounted; NULL for the root of the volume';
COMMENT ON COLUMN volume_mounts.access IS
    'read or write; the application validates the value';
COMMENT ON COLUMN volume_mounts.operation_id IS
    'The operation that reserved this mount';
