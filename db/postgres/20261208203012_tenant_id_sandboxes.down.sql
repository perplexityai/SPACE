SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Remove sandboxes.tenant_id and its triggers. Nothing reads the column, so
-- no binary depends on it. The trigger functions go too; the later
-- migrations that also use them are rolled back first.
DROP TRIGGER sandboxes_refuse_tenant_id_change ON public.sandboxes;
DROP TRIGGER sandboxes_fill_tenant_id ON public.sandboxes;
-- squawk-ignore ban-drop-column
ALTER TABLE sandboxes DROP COLUMN tenant_id;
DROP FUNCTION public.refuse_tenant_id_change();
DROP FUNCTION public.fill_tenant_id_from_org();
