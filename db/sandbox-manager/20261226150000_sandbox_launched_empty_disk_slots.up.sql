-- The empty disk slots the sandbox's VM was launched with, and the node
-- execution they were written for. An older release writes neither column.
-- It has no slots, so its rows take 0, and a count does not apply to an
-- execution it starts. NULL count: not known.
ALTER TABLE sandboxes ADD COLUMN launched_empty_disk_slots INTEGER DEFAULT 0;
ALTER TABLE sandboxes ADD COLUMN launched_empty_disk_slots_execution TEXT;
