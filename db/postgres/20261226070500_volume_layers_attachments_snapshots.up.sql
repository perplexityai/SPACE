SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;

-- New volume columns and the tables for mounts, attachments, layers and
-- snapshots. pplx-space-volume-store owns the tables. Additive: no existing
-- column or table changes, and no release reads or writes what this adds yet.
--
-- The ACCESS EXCLUSIVE lock on volumes is taken before any change, so that it
-- is not upgraded from the weaker lock that a new foreign key to volumes takes.
--
-- Foreign keys point only at volumes and volume_layers. They have no
-- ON DELETE action, so a volume that any of these rows names cannot be
-- deleted.
-- Node ids are plain values with no foreign key.
--
-- Refuse while a volume is bound, mounted or has a file system: the new tables
-- start empty, and nothing moves that state into them.
DO $$
DECLARE
    volume_count BIGINT;
BEGIN
    SELECT COUNT(*) INTO volume_count
      FROM volumes
     WHERE bind_state <> 'available'
        OR bound_sandbox_id IS NOT NULL
        OR node_id IS NOT NULL
        OR node_asked_at IS NOT NULL
        OR formatted_at IS NOT NULL
        OR filesystem_uuid IS NOT NULL;
    IF volume_count > 0 THEN
        RAISE EXCEPTION
            'cannot add the volume tables while % volume(s) are bound, mounted or formatted',
            volume_count
            USING ERRCODE = 'object_in_use';
    END IF;
END;
$$;

-- Check again under the lock, at READ COMMITTED, so that a write committed
-- while this waited is still refused.
LOCK TABLE volumes IN ACCESS EXCLUSIVE MODE;

DO $$
DECLARE
    volume_count BIGINT;
BEGIN
    SELECT COUNT(*) INTO volume_count
      FROM volumes
     WHERE bind_state <> 'available'
        OR bound_sandbox_id IS NOT NULL
        OR node_id IS NOT NULL
        OR node_asked_at IS NOT NULL
        OR formatted_at IS NOT NULL
        OR filesystem_uuid IS NOT NULL;
    IF volume_count > 0 THEN
        RAISE EXCEPTION
            'cannot add the volume tables while % volume(s) are bound, mounted or formatted',
            volume_count
            USING ERRCODE = 'object_in_use';
    END IF;
END;
$$;

ALTER TABLE volumes
    ADD COLUMN fencing_token BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN lifetime TEXT NOT NULL DEFAULT 'sandbox',
    ADD COLUMN volume_type TEXT NOT NULL DEFAULT 's3',
    ADD COLUMN settings JSONB NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN current_layer_id UUID,
    ADD COLUMN delete_requested_at TIMESTAMPTZ,
    ADD COLUMN deleted_at TIMESTAMPTZ;

CREATE TABLE volume_layers (
    id UUID NOT NULL,
    volume_id UUID NOT NULL,
    parent_id UUID,
    storage_type TEXT NOT NULL,
    storage_location JSONB NOT NULL,
    size_bytes BIGINT NOT NULL,
    content_sha256 BYTEA NOT NULL,
    source_node_id UUID NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    backup_completed_at TIMESTAMPTZ,
    delete_requested_at TIMESTAMPTZ,
    deleted_at TIMESTAMPTZ,
    CONSTRAINT volume_layers_pkey PRIMARY KEY (id),
    CONSTRAINT volume_layers_deleted_at_check CHECK (
        deleted_at IS NULL OR delete_requested_at IS NOT NULL
    ),
    CONSTRAINT volume_layers_volume_id_fkey FOREIGN KEY (volume_id) REFERENCES volumes (id),
    CONSTRAINT volume_layers_parent_id_fkey FOREIGN KEY (parent_id) REFERENCES volume_layers (id),
    CONSTRAINT volume_layers_storage_location_check CHECK (CASE
        WHEN jsonb_typeof(storage_location) <> 'object' THEN false
        WHEN storage_type = 's3' THEN
                jsonb_typeof(storage_location->'bucket') IS NOT DISTINCT FROM 'string'
            AND jsonb_typeof(storage_location->'object_key') IS NOT DISTINCT FROM 'string'
            AND storage_location->>'bucket' <> '' AND storage_location->>'object_key' <> ''
            AND storage_location - 'bucket' - 'object_key' = '{}'::jsonb
        ELSE false END)
);

CREATE INDEX volume_layers_parent_id_idx ON volume_layers (parent_id, deleted_at);
CREATE INDEX volume_layers_volume_id_idx
    ON volume_layers (volume_id, deleted_at, delete_requested_at);
CREATE INDEX volume_layers_source_node_id_idx
    ON volume_layers (source_node_id, deleted_at, backup_completed_at);
CREATE INDEX volume_layers_deleted_at_idx ON volume_layers (deleted_at, delete_requested_at);

-- NOT VALID: every later write is checked, and the existing rows, where the
-- new columns are NULL, are not scanned under the lock.
ALTER TABLE volumes
    ADD CONSTRAINT volumes_current_layer_id_fkey
        FOREIGN KEY (current_layer_id) REFERENCES volume_layers (id) NOT VALID,
    ADD CONSTRAINT volumes_deleted_at_check CHECK (
        deleted_at IS NULL OR delete_requested_at IS NOT NULL
    ) NOT VALID;

CREATE TABLE sandbox_mounts (
    id UUID NOT NULL,
    sandbox_id UUID NOT NULL,
    path TEXT NOT NULL,
    source_type TEXT NOT NULL,
    volume_id UUID,
    access TEXT NOT NULL,
    credential_reference_id UUID,
    source_settings JSONB NOT NULL DEFAULT '{}'::jsonb,
    operation_id UUID NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    mounted_at TIMESTAMPTZ,
    failure_reason TEXT,
    unmounted_at TIMESTAMPTZ,
    CONSTRAINT sandbox_mounts_pkey PRIMARY KEY (id),
    CONSTRAINT sandbox_mounts_volume_id_fkey FOREIGN KEY (volume_id) REFERENCES volumes (id),
    CONSTRAINT sandbox_mounts_path_check CHECK (octet_length(path) <= 1024),
    CONSTRAINT sandbox_mounts_access_check CHECK (access IN ('read', 'write')),
    CONSTRAINT sandbox_mounts_volume_id_check CHECK (
        (volume_id IS NOT NULL) = (source_type = 'volume')
    ),
    CONSTRAINT sandbox_mounts_failure_reason_check CHECK (
        failure_reason IS NULL OR (mounted_at IS NULL AND unmounted_at IS NOT NULL)
    )
);

CREATE UNIQUE INDEX sandbox_mounts_sandbox_id_path_key
    ON sandbox_mounts (sandbox_id, unmounted_at, path) NULLS NOT DISTINCT;
-- For finding the mounts of an operation that are not yet mounted or ended.
CREATE INDEX sandbox_mounts_operation_id_idx
    ON sandbox_mounts (operation_id, mounted_at, unmounted_at);
CREATE INDEX sandbox_mounts_volume_id_idx ON sandbox_mounts (volume_id, unmounted_at);
CREATE INDEX sandbox_mounts_unmounted_at_idx ON sandbox_mounts (unmounted_at, sandbox_id);

CREATE TABLE volume_attachments (
    id UUID NOT NULL,
    volume_id UUID NOT NULL,
    sandbox_id UUID NOT NULL,
    access TEXT NOT NULL,
    slot BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    detached_at TIMESTAMPTZ,
    CONSTRAINT volume_attachments_pkey PRIMARY KEY (id),
    CONSTRAINT volume_attachments_volume_id_fkey FOREIGN KEY (volume_id) REFERENCES volumes (id),
    CONSTRAINT volume_attachments_access_check CHECK (access IN ('read', 'write')),
    CONSTRAINT volume_attachments_slot_check CHECK (slot >= 0)
);

CREATE UNIQUE INDEX volume_attachments_volume_id_sandbox_id_key
    ON volume_attachments (volume_id, detached_at, sandbox_id) NULLS NOT DISTINCT;
CREATE UNIQUE INDEX volume_attachments_sandbox_id_slot_key
    ON volume_attachments (sandbox_id, detached_at, slot) NULLS NOT DISTINCT;
CREATE INDEX volume_attachments_detached_at_idx
    ON volume_attachments (detached_at, sandbox_id);

CREATE TABLE volume_snapshots (
    id UUID NOT NULL,
    volume_id UUID NOT NULL,
    layer_id UUID NOT NULL,
    artifact_origin TEXT NOT NULL,
    sandbox_id UUID,
    local_artifact_id UUID,
    slot BIGINT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    deleted_at TIMESTAMPTZ,
    CONSTRAINT volume_snapshots_pkey PRIMARY KEY (id),
    CONSTRAINT volume_snapshots_volume_id_fkey FOREIGN KEY (volume_id) REFERENCES volumes (id),
    CONSTRAINT volume_snapshots_layer_id_fkey
        FOREIGN KEY (layer_id) REFERENCES volume_layers (id),
    CONSTRAINT volume_snapshots_slot_check CHECK (slot >= 0)
);

CREATE UNIQUE INDEX volume_snapshots_local_artifact_id_volume_id_key
    ON volume_snapshots (local_artifact_id, volume_id);
CREATE INDEX volume_snapshots_sandbox_id_idx ON volume_snapshots (sandbox_id, deleted_at);
CREATE INDEX volume_snapshots_layer_id_idx ON volume_snapshots (layer_id, deleted_at);

COMMENT ON TABLE sandbox_mounts IS
    'One row per path mounted in a sandbox; ended rows stay';
COMMENT ON TABLE volume_attachments IS
    'Attachments of volumes to sandboxes; a detached one keeps its row';
COMMENT ON TABLE volume_layers IS
    'One row per saved layer file of a volume';
COMMENT ON COLUMN volume_layers.volume_id IS
    'Volume this layer was saved from';
COMMENT ON COLUMN volume_layers.parent_id IS
    'Layer directly under this one; NULL for a bottom layer';
COMMENT ON COLUMN volume_layers.storage_type IS
    'Kind of store that holds the file; decides the shape of storage_location';
COMMENT ON COLUMN volume_layers.storage_location IS
    'Where the file is in that store; for s3, bucket and object_key';
COMMENT ON COLUMN volume_layers.source_node_id IS
    'Node that produced the file, which has the only copy until backup_completed_at is set';
COMMENT ON COLUMN volume_layers.backup_completed_at IS
    'When this layer and every layer under it stopped depending on the nodes that produced them';
COMMENT ON TABLE volume_snapshots IS
    'Volume layers recorded for sandbox snapshots';
