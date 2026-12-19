SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Volumes created by POST /v1/volumes. pplx-space-volume-store owns this table.
-- Additive: no existing table changes, and no release writes the table yet.
--
-- The owner is stored as sandboxes store theirs: the effective user in
-- user_id and its organization in org_id. Like sandboxes' foreign keys, these
-- have no ON DELETE action, so an organization or a user that owns a volume
-- cannot be deleted until the volume is.
CREATE TABLE volumes (
    id UUID NOT NULL,
    org_id UUID NOT NULL,
    user_id UUID NOT NULL,
    tenant_id UUID,
    created_by TEXT,
    limit_mib BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT volumes_pkey PRIMARY KEY (id),
    -- Lets a later table reference a volume together with its organization.
    CONSTRAINT volumes_id_org_id_key UNIQUE (id, org_id),
    CONSTRAINT volumes_org_id_fkey FOREIGN KEY (org_id) REFERENCES organizations(id),
    CONSTRAINT volumes_user_id_fkey FOREIGN KEY (user_id) REFERENCES users(id),
    CONSTRAINT volumes_limit_mib_check CHECK (limit_mib BETWEEN 1 AND 524288)
);

-- Deleting an organization or a user checks this table for rows that
-- reference it. These keep that check from scanning the table, as
-- idx_sandboxes_org_id and idx_sandboxes_user_id do for sandboxes.
CREATE INDEX volumes_org_id_idx ON volumes (org_id);
CREATE INDEX volumes_user_id_idx ON volumes (user_id);

COMMENT ON TABLE volumes IS
    'Volumes created through the public API; one row per volume';
COMMENT ON COLUMN volumes.user_id IS
    'The user that owns the volume, a member of org_id; never returned by the API';
COMMENT ON COLUMN volumes.tenant_id IS
    'Tenant tag copied from the request; never returned by the API and grants no access';
COMMENT ON COLUMN volumes.created_by IS
    'Upstream subject id of a federated creator; NULL for a local owner';
COMMENT ON COLUMN volumes.limit_mib IS
    'Size limit in MiB, 1 to 524288 (MAX_VOLUME_MIB, 512 GiB)';
