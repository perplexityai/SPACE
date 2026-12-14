SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Remove sandboxes.tenant_id and its trigger. Nothing reads the column, so no
-- binary depends on it; a binary that writes it must be rolled back first.
DROP TRIGGER sandboxes_refuse_tenant_id_change ON public.sandboxes;
-- squawk-ignore ban-drop-column
ALTER TABLE sandboxes DROP COLUMN tenant_id;
DROP FUNCTION public.refuse_tenant_id_change();
