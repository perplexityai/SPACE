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

-- A tenant, once set, never changes, with one exception: a row tagged with
-- the nil tenant may move to a real tenant, so rows created before their
-- caller sent the header can be settled later. NULL to a value stays allowed
-- for the same reason.
CREATE FUNCTION public.refuse_tenant_id_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF OLD.tenant_id IS NOT NULL
       AND OLD.tenant_id <> '00000000-0000-0000-0000-000000000000'::uuid
       AND NEW.tenant_id IS DISTINCT FROM OLD.tenant_id THEN
        RAISE EXCEPTION 'tenant_id of a % row cannot change', TG_TABLE_NAME
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER sandboxes_refuse_tenant_id_change
    BEFORE UPDATE OF tenant_id ON public.sandboxes
    FOR EACH ROW EXECUTE FUNCTION public.refuse_tenant_id_change();

COMMENT ON COLUMN sandboxes.tenant_id IS
    'The owning tenant (tenant identity RFC): x-tenant-id as the caller sent it, or the nil UUID when it sent none. NULL on rows that predate it or whose writer does not set it. Never changes once set, except from the nil UUID. Not read yet.';
