SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- node_runtime_installations.version_sort_key has no readers or writers; drop
-- it along with its CHECK constraint, comment, and index
-- node_runtime_installations_runtime_version_sort_key_idx.
ALTER TABLE node_runtime_installations
    -- squawk-ignore ban-drop-column
    DROP COLUMN version_sort_key;

COMMENT ON COLUMN runtime_environments.version_sort_key IS
    'Runtime version as integers in comparison order, computed by the runtime adapter; NULL means the version has no integer form, not the lowest version';
