SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Remove templates.tenant_id and its triggers. Nothing reads the column.
DROP TRIGGER templates_refuse_tenant_id_change ON public.templates;
DROP TRIGGER templates_fill_tenant_id ON public.templates;
-- squawk-ignore ban-drop-column
ALTER TABLE templates DROP COLUMN tenant_id;
