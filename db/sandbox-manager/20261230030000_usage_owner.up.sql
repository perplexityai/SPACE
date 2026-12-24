ALTER TABLE sandboxes ADD COLUMN usage_owner_json TEXT;

-- Only a first boot inherits Create's owner. A replacement execution must never
-- keep the prior one, including when a rolled back binary that does not know
-- the column starts it.
-- space-allow-rollback-unsafe: clear_replaced_usage_owner: schema: the trigger only clears usage_owner_json, added above, which the previous release never reads or writes, so its own update of node_execution_id behaves as before
CREATE TRIGGER clear_replaced_usage_owner
AFTER UPDATE OF node_execution_id ON sandboxes
WHEN NEW.node_execution_id IS NOT OLD.node_execution_id
 AND OLD.state != 'created'
 AND NEW.usage_owner_json IS NOT NULL
BEGIN
    UPDATE sandboxes SET usage_owner_json = NULL WHERE id = NEW.id;
END;
