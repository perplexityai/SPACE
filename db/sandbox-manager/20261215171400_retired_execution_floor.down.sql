-- Image rollback leaves the guards installed. Never forget a live floor.
CREATE TEMP TABLE require_empty_retirements (n INTEGER CHECK (n = 0));
INSERT INTO require_empty_retirements SELECT COUNT(*) FROM sandboxes WHERE retiring_execution IS NOT NULL;
INSERT INTO require_empty_retirements SELECT COUNT(*) FROM sandbox_execution_delete_receipts WHERE retired_through IS NOT NULL;
DROP TABLE require_empty_retirements;
DROP TRIGGER block_retired_activation;
DROP TRIGGER retain_execution_floor;
DROP TRIGGER complete_retired_execution;
DROP TRIGGER guard_retiring_execution;
ALTER TABLE sandbox_execution_delete_receipts DROP COLUMN retired_through;
ALTER TABLE sandboxes DROP COLUMN retiring_execution;
