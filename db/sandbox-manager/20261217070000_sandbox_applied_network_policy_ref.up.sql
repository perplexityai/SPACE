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
-- The applied generation and source applied_network_policy_ref was recorded
-- with. A release that doesn't know the reference can change the applied
-- generation or source on the same gateway, so the reference counts only while
-- both still match.
ALTER TABLE sandboxes ADD COLUMN applied_network_policy_ref_generation INTEGER;
ALTER TABLE sandboxes ADD COLUMN applied_network_policy_ref_source TEXT;
-- Who owned the applied policy, cluster or local, or empty when not recorded.
-- Cluster and local policies number their generations separately, so an
-- older generation is refused only from the same owner.
ALTER TABLE sandboxes ADD COLUMN applied_network_policy_authority TEXT NOT NULL DEFAULT '';
