-- Releases before these columns don't read the installed reference. Dropping
-- them leaves the applied generation and source they use intact.
ALTER TABLE sandboxes DROP COLUMN applied_network_policy_authority;
ALTER TABLE sandboxes DROP COLUMN applied_network_policy_ref_source;
ALTER TABLE sandboxes DROP COLUMN applied_network_policy_ref_generation;
ALTER TABLE sandboxes DROP COLUMN applied_network_policy_ref_netgtw_pid;
ALTER TABLE sandboxes DROP COLUMN applied_network_policy_ref;
