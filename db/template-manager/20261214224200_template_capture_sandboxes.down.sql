-- Image rollback keeps the journal. An explicit downgrade must not orphan work.
CREATE TEMP TABLE require_empty_capture_journal (pending INTEGER);
CREATE TEMP TRIGGER refuse_pending_capture_rollback
BEFORE INSERT ON require_empty_capture_journal
BEGIN
    SELECT RAISE(ABORT, 'template_capture_sandboxes has pending cleanup; see db/README.md');
END;
INSERT INTO require_empty_capture_journal SELECT 1 FROM template_capture_sandboxes LIMIT 1;
DROP TABLE require_empty_capture_journal;
DROP TABLE template_capture_sandboxes;
