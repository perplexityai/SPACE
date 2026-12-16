-- The deletion receipt is emitted only at completion, never at admission.
-- While the worker owns the row, even a rolled-back binary must keep the
-- execution, artifact and completion it claimed. The normal acknowledgement
-- may mark the same node execution retired.
ALTER TABLE sandboxes ADD COLUMN retiring_execution INTEGER;
ALTER TABLE sandbox_execution_delete_receipts ADD COLUMN retired_through INTEGER;

-- space-allow-rollback-unsafe: guard_retiring_execution: schema: old workers retry the same delete intent and acknowledge the same node execution
CREATE TRIGGER guard_retiring_execution BEFORE UPDATE ON sandboxes
WHEN OLD.retiring_execution IS NOT NULL AND (
    NEW.retiring_execution IS NOT OLD.retiring_execution
    OR NEW.state IS NOT 'deleting' OR NEW.cleanup_completion IS NOT 'delete_row'
    OR NEW.cleanup_keep_filesystem IS NOT 0
    OR NEW.node_execution_id IS NOT OLD.node_execution_id
    OR NEW.previous_node_execution_id IS NOT NULL
    OR NEW.space_api_route_execution_generation IS NOT OLD.retiring_execution
    OR NEW.space_api_route_pod_uid IS NOT OLD.space_api_route_pod_uid
    OR NEW.space_api_route_activation_attempt_id IS NOT OLD.space_api_route_activation_attempt_id
    OR NEW.current_local_artifact_id IS NOT OLD.current_local_artifact_id
)
BEGIN
    SELECT RAISE(ABORT, 'retired execution cleanup owns this runtime');
END;

-- space-allow-rollback-unsafe: complete_retired_execution: schema: old DeleteRow also writes the execution receipt before deleting the row
CREATE TRIGGER complete_retired_execution AFTER DELETE ON sandboxes
WHEN OLD.retiring_execution IS NOT NULL
BEGIN
    UPDATE sandbox_execution_delete_receipts
       SET retired_through = OLD.retiring_execution
     WHERE sandbox_id = OLD.id AND execution_generation >= OLD.retiring_execution;
    SELECT RAISE(ABORT, 'missing retired execution receipt') WHERE changes() <> 1;
END;

-- The ordinary teardown answer still expires. The activation floor cannot:
-- a kubelet may retry a pod long after the node was unsealed.
-- space-allow-rollback-unsafe: retain_execution_floor: schema: old receipt pruning skips only the new durable floors
CREATE TRIGGER retain_execution_floor BEFORE DELETE ON sandbox_execution_delete_receipts
WHEN OLD.retired_through IS NOT NULL
BEGIN
    SELECT RAISE(IGNORE);
END;

-- Create, start and restore all arm an episode in the transaction authorizing
-- allocation, including first requests and retries after local row removal.
-- Quarantine adoption instead requests cleanup with the recovery generation.
-- Neither missing nor contradictory evidence establishes a successor.
-- space-allow-rollback-unsafe: block_retired_activation: schema: old activation writers also arm before allocation; refuse unknown or retired generations only on reclaimed IDs
CREATE TRIGGER block_retired_activation BEFORE INSERT ON sandbox_cleanup_episodes
WHEN EXISTS (
    SELECT 1 FROM sandbox_execution_delete_receipts
     WHERE sandbox_id = NEW.sandbox_id AND retired_through IS NOT NULL
       AND (typeof(COALESCE(NEW.execution_generation, NEW.recovery_execution_generation)) <> 'integer'
            OR COALESCE(NEW.execution_generation, NEW.recovery_execution_generation) <= retired_through
            OR NEW.execution_generation <> NEW.recovery_execution_generation)
)
BEGIN
    SELECT RAISE(ABORT, 'execution retired on this node');
END;
