-- Rows admitted before this migration keep their original disk/NIC contract.
CREATE TABLE local_template_policies (
    template TEXT PRIMARY KEY NOT NULL,
    policy TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK (revision > 0)
);
INSERT INTO local_template_policies (template, policy, revision)
VALUES ('linux:local', '{"version":"v1","egress":{"default_action":"deny","allow":[],"deny":[]}}', 1);
ALTER TABLE local_sandboxes ADD COLUMN policy_override TEXT;
-- NULL is an unmanaged legacy disk or a process workspace, never "allow".
ALTER TABLE local_sandboxes ADD COLUMN policy_revision INTEGER CHECK (policy_revision > 0);
ALTER TABLE local_sandboxes ADD COLUMN gateway_revision INTEGER;
ALTER TABLE local_sandboxes ADD COLUMN gateway_pid INTEGER;
