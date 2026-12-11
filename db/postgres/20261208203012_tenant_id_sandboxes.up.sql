SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- The tenant that owns the sandbox, as the tenant identity RFC
-- (docs/space/rfcs/2026-12-07-tenant-identity.md) defines it: the caller's own
-- ID, global and never changed after insert.
--
-- Until the organization model is removed, the value is derived from the
-- row's organization by the insert trigger below: `upstream_org_id` for a
-- federated organization and `id` for a local one. That is exactly the tenant
-- reference the credential manager sends the key broker today
-- (crates/l40_api/credmgr/server/src/intermediate_key_identity.rs), so a
-- customer-managed key bound to it stays valid and nothing is rewrapped.
--
-- The trigger fills every insert, from any writer and any binary, so no
-- writer changes with this migration and a rollback needs nothing. Forks and
-- restores insert with their parent's org_id and so inherit its tenant.
-- `upstream_org_id` is never updated, so the derived value cannot go stale.
--
-- Rows that predate this migration stay NULL. There is no backfill: they keep
-- resolving through org_id, and the switch to tenant_id settles whatever is
-- still alive then. Nothing reads the column yet, so it has no index.
--
-- Nullable with no default: adding it changes only the catalog. The CHECK
-- holds it to the 1..128 characters `organizations.upstream_org_id` already
-- allows. It is NOT VALID so adding it scans nothing; every existing row is
-- NULL and new writes are checked either way.

-- A writer may also set tenant_id itself, but while org_id exists the two
-- must agree: an insert whose tenant_id differs from its organization's is
-- refused, so the column can never point a customer-managed key elsewhere.
CREATE FUNCTION public.fill_tenant_id_from_org() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    org_tenant text;
BEGIN
    IF NEW.org_id IS NULL THEN
        RETURN NEW;
    END IF;
    SELECT COALESCE(o.upstream_org_id, o.id::text)
      INTO org_tenant
      FROM public.organizations o
     WHERE o.id = NEW.org_id;
    IF NEW.tenant_id IS NULL THEN
        NEW.tenant_id := org_tenant;
    ELSIF org_tenant IS NOT NULL AND NEW.tenant_id <> org_tenant THEN
        RAISE EXCEPTION 'tenant_id of a % row does not match its organization', TG_TABLE_NAME
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$;

-- A tenant, once set, never changes. NULL to a value stays allowed so the
-- later switch can settle rows that predate the column.
CREATE FUNCTION public.refuse_tenant_id_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF OLD.tenant_id IS NOT NULL AND NEW.tenant_id IS DISTINCT FROM OLD.tenant_id THEN
        RAISE EXCEPTION 'tenant_id of a % row cannot change', TG_TABLE_NAME
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$;

ALTER TABLE sandboxes
    ADD COLUMN tenant_id text,
    ADD CONSTRAINT sandboxes_tenant_id_check
        CHECK (tenant_id IS NULL OR char_length(tenant_id) BETWEEN 1 AND 128)
        NOT VALID;

CREATE TRIGGER sandboxes_fill_tenant_id
    BEFORE INSERT ON public.sandboxes
    FOR EACH ROW EXECUTE FUNCTION public.fill_tenant_id_from_org();

CREATE TRIGGER sandboxes_refuse_tenant_id_change
    BEFORE UPDATE OF tenant_id ON public.sandboxes
    FOR EACH ROW EXECUTE FUNCTION public.refuse_tenant_id_change();

COMMENT ON COLUMN sandboxes.tenant_id IS
    'The owning tenant (tenant identity RFC). Filled on insert from org_id by sandboxes_fill_tenant_id; NULL on rows that predate it. Never changes once set. Not read yet.';
