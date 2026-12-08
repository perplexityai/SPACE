SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Remove node_groups.tenant_id and its triggers. Nothing reads the column.
DROP TRIGGER node_groups_refuse_tenant_id_change ON public.node_groups;
DROP TRIGGER node_groups_fill_tenant_id ON public.node_groups;
-- squawk-ignore ban-drop-column
ALTER TABLE node_groups DROP COLUMN tenant_id;
