-- The reference of the network policy the sandbox's gateway installed,
-- recorded with the applied generation and source when the gateway checks a
-- pulled policy's digest. Empty when no checked reference was recorded,
-- including on rows a release before this column wrote, and cleared with the
-- applied record when the gateway changes.
ALTER TABLE sandboxes ADD COLUMN applied_network_policy_ref TEXT NOT NULL DEFAULT '';
-- The gateway that recorded applied_network_policy_ref. A release that doesn't
-- know the reference keeps it when it replaces the gateway, so the reference
-- counts only while this is the sandbox's gateway.
ALTER TABLE sandboxes ADD COLUMN applied_network_policy_ref_netgtw_pid INTEGER;
