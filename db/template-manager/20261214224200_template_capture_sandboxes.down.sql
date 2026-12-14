-- Image rollback keeps the journal. An explicit downgrade must not orphan work.
CREATE TEMP TABLE require_empty_capture_journal (pending INTEGER CHECK (pending = 0));
INSERT INTO require_empty_capture_journal SELECT EXISTS (SELECT 1 FROM template_capture_sandboxes);
DROP TABLE require_empty_capture_journal;
DROP TABLE template_capture_sandboxes;
