SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- The tenant that owns the sandbox, as the tenant identity RFC
-- (docs/space/rfcs/2026-12-07-tenant-identity.md) defines it: a UUID the
-- caller sends as `x-tenant-id`, or the nil UUID
-- (00000000-0000-0000-0000-000000000000) when it sends none. SPACE trusts the
-- caller and stores the value as sent; it is never compared with org_id.
--
-- Writers set the column themselves. There is no insert trigger: a binary
-- older than the one that writes it, and any other writer that does not set
-- it, leaves it NULL, so a rollback needs nothing. Rows that predate this
-- migration stay NULL. Nothing reads the column yet, so it has no index.
--
-- Nullable with no default: adding it changes only the catalog.
ALTER TABLE sandboxes ADD COLUMN tenant_id uuid;

COMMENT ON COLUMN sandboxes.tenant_id IS
    'The owning tenant (tenant identity RFC): x-tenant-id as the caller sent it, or the nil UUID when it sent none. NULL on rows that predate it or whose writer does not set it. Not read yet.';
