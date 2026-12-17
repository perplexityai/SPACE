-- Releases before this column don't read the installed reference. Dropping it
-- leaves the applied generation and source they use intact.
ALTER TABLE sandboxes DROP COLUMN applied_network_policy_ref;
