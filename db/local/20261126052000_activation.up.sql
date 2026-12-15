-- Pre-existing and interrupted creates used create-and-start semantics.
ALTER TABLE local_operations ADD COLUMN autostart INTEGER NOT NULL DEFAULT 1;
ALTER TABLE local_sandboxes ADD COLUMN execution_id TEXT;
ALTER TABLE local_sandboxes ADD COLUMN execution_socket TEXT;
