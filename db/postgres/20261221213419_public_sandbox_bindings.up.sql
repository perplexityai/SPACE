SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- A caller-chosen key bound to the one sandbox create it may ever name.
-- pplx-space-public-operation-store owns this table.
-- Additive: no existing table changes, and no earlier release reads or
-- writes the table.
--
-- A client that drives sandboxes under identifiers of its own, and that can
-- lose its memory of a create between sending it and reading the answer,
-- needs two things the idempotency records do not give it: a pairing from
-- its identifier to the sandbox that outlives a record's expiry, and a way
-- to give the identifier up that a create still in flight cannot undo.
--
-- A row is written in the transaction that admits the create, so the pairing
-- and the create's operation commit together or not at all. Releasing a key
-- stamps released_at, inserting the row when no create was admitted, and a
-- released key is never bound again: a create that arrives after the release
-- finds the row and is refused. The primary key is the whole guard: the
-- second of two concurrent writers of a key waits for the first and then
-- sees its row. Neither writer takes any other lock.
--
-- The organization key cascades because organizations are deleted by a store
-- that does not know this table, and a deleted organization's keys guard
-- nothing. The primary key leads with org_id, so that delete finds its rows
-- without a scan. operation_id and sandbox_id are not foreign keys: the
-- operation is deleted when its retention ends and the sandbox row is written
-- only when the operation runs, and the pairing has to hold across both.
CREATE TABLE public_sandbox_bindings (
    org_id UUID NOT NULL,
    binding_key TEXT NOT NULL,
    request_fingerprint TEXT,
    operation_id UUID,
    sandbox_id UUID,
    released_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT public_sandbox_bindings_pkey PRIMARY KEY (org_id, binding_key),
    CONSTRAINT public_sandbox_bindings_org_id_fkey FOREIGN KEY (org_id)
        REFERENCES organizations(id) ON DELETE CASCADE
);

COMMENT ON TABLE public_sandbox_bindings IS
    'Caller-chosen keys, each bound to at most one sandbox create; one row per key an organization has bound or released';
COMMENT ON COLUMN public_sandbox_bindings.binding_key IS
    'The key from the request path; the application keeps it within 1 to 128 URL-unreserved characters';
COMMENT ON COLUMN public_sandbox_bindings.request_fingerprint IS
    'Fingerprint of the create request the key was bound with; NULL with operation_id and sandbox_id on a key released before any create was admitted';
COMMENT ON COLUMN public_sandbox_bindings.operation_id IS
    'The create''s operation, which may no longer be retained';
COMMENT ON COLUMN public_sandbox_bindings.sandbox_id IS
    'The sandbox the create targets, whether or not the create has run';
COMMENT ON COLUMN public_sandbox_bindings.released_at IS
    'When the caller first gave the key up; a released key takes no create';
