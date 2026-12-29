SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- What a mount needs of a volume beyond its bind state: the node that holds
-- its bytes, the file system on it, a counter for the commands to the node,
-- two marks of how far a mount came, and the slot at which a bound volume's
-- disk is connected to its sandbox.
-- pplx-space-volume-store owns both tables. Additive: no release reads or
-- writes the new columns or the new table yet. The store writes each column
-- under the lock of the volumes row.
--
-- node_id is the node that was asked to hold the volume; NULL while no node
-- was asked. It has no foreign key: a node row can be removed while a volume
-- still names the node, and the volume must keep the name.
--
-- filesystem_uuid is the UUID of the file system of the volume. The store
-- sets it once, before a node is asked to make the file system, and never
-- changes it.
--
-- node_asked_at is set before the first command of a mount goes to a node,
-- and cleared when the volume is free again. While it is set the mount cannot
-- be cancelled: a node may hold the disk.
--
-- formatted_at is set once, after the node answered that the file system is
-- made.
--
-- command_counter goes up by one with each operation that the store starts
-- on the volume, so that a node can tell a command of an earlier operation
-- from one of a later. The default is a constant: the existing rows get 0
-- without a rewrite of the table, and a release that does not know the
-- column inserts volumes with 0.
ALTER TABLE volumes
    ADD COLUMN node_id UUID,
    ADD COLUMN filesystem_uuid UUID,
    ADD COLUMN node_asked_at TIMESTAMPTZ,
    ADD COLUMN formatted_at TIMESTAMPTZ,
    ADD COLUMN command_counter BIGINT NOT NULL DEFAULT 0;

COMMENT ON COLUMN volumes.node_id IS
    'The node that was asked to hold the volume; NULL while none was';
COMMENT ON COLUMN volumes.filesystem_uuid IS
    'The UUID of the file system of the volume; NULL until a mount sets it; set once';
COMMENT ON COLUMN volumes.node_asked_at IS
    'When the mount in progress first asked a node; NULL before that and when the volume is free';
COMMENT ON COLUMN volumes.formatted_at IS
    'When the node answered that the file system is made; NULL until then; set once';
COMMENT ON COLUMN volumes.command_counter IS
    'How many operations the store has started on the volume; only goes up';

-- One row for each bound volume: the slot of its sandbox at which its disk is
-- connected, from the time the mount is reserved until the volume is
-- released. The store picks the slot under the lock of the volumes row.
--
-- The primary key gives a slot of a sandbox to one volume. Two reservations
-- of two volumes for one sandbox lock two different volumes rows, so they can
-- pick the same slot at the same time; the key refuses the second, and the
-- store then takes the next slot.
--
-- The foreign key makes the sandbox of a row the one that its volume is bound
-- to, as for volume_mounts: a row for another sandbox, and a change of the
-- bound sandbox while the row exists, are refused, and so is the delete of
-- the volume. It has no ON DELETE action, and there is no foreign key to
-- sandboxes.
--
-- The range of a slot and the number of slots of a sandbox are the
-- application's.
CREATE TABLE volume_device_slots (
    sandbox_id UUID NOT NULL,
    slot BIGINT NOT NULL,
    volume_id UUID NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT volume_device_slots_pkey PRIMARY KEY (sandbox_id, slot),
    CONSTRAINT volume_device_slots_volume_id_sandbox_id_key UNIQUE (volume_id, sandbox_id),
    CONSTRAINT volume_device_slots_volume_id_sandbox_id_fkey
        FOREIGN KEY (volume_id, sandbox_id) REFERENCES volumes (id, bound_sandbox_id)
);

COMMENT ON TABLE volume_device_slots IS
    'The slot of its sandbox at which the disk of a bound volume is connected; one row per bound volume';
COMMENT ON COLUMN volume_device_slots.sandbox_id IS
    'The sandbox of the slot; always the bound_sandbox_id of the volume';
COMMENT ON COLUMN volume_device_slots.slot IS
    'The number of the slot in the sandbox, from 0; the application keeps the range';
