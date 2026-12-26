SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

ALTER TABLE node_runtime_installations
    ADD COLUMN version_sort_key INT[],
    ADD CONSTRAINT node_runtime_installations_version_sort_key_check CHECK (
        version_sort_key::TEXT ~ '^\{[0-9]+(,[0-9]+)*\}$'
    ) NOT VALID;

CREATE INDEX node_runtime_installations_runtime_version_sort_key_idx
    ON node_runtime_installations (runtime, version_sort_key);

COMMENT ON COLUMN node_runtime_installations.version_sort_key IS
    'Runtime version as integers in comparison order, computed by the runtime adapter; NULL means no key, because it is not computed yet or the version has no integer form, not the lowest version';

COMMENT ON COLUMN runtime_environments.version_sort_key IS
    'Runtime version as integers in comparison order, as on node_runtime_installations; NULL means the version has no integer form, not the lowest version';
