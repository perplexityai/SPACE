SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- templates.tenant_id, the same column, check and triggers as
-- 20261208203012_tenant_id_sandboxes, which explains them and defines the
-- trigger functions. Generic templates have no org_id and keep tenant_id NULL.
ALTER TABLE templates
    ADD COLUMN tenant_id text,
    ADD CONSTRAINT templates_tenant_id_check
        CHECK (tenant_id IS NULL OR char_length(tenant_id) BETWEEN 1 AND 128)
        NOT VALID;

CREATE TRIGGER templates_fill_tenant_id
    BEFORE INSERT ON public.templates
    FOR EACH ROW EXECUTE FUNCTION public.fill_tenant_id_from_org();

CREATE TRIGGER templates_refuse_tenant_id_change
    BEFORE UPDATE OF tenant_id ON public.templates
    FOR EACH ROW EXECUTE FUNCTION public.refuse_tenant_id_change();

COMMENT ON COLUMN templates.tenant_id IS
    'The owning tenant (tenant identity RFC), NULL when org_id is NULL. Filled on insert from org_id by templates_fill_tenant_id; NULL on rows that predate it. Never changes once set. Not read yet.';
