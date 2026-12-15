SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Rollout campaigns move many subjects (template releases, sandboxes or
-- nodes) from one version to another, paced per node and per cluster, with a
-- canary, a failure budget, and an operator's pause, resume and abort. Items
-- track each subject through its move. These tables are the kind-neutral
-- successor of runtime_upgrade_campaigns and runtime_upgrade_items, which
-- stay as they are: nothing moves between them.
--
-- Kind, phase and subject kind are bound through closed Rust enums by their
-- store, so their value sets aren't enforced here, and a new kind needs no
-- migration. Each kind's store code also says what from_ref and to_ref hold
-- and which parameters it takes, so the schema bounds them only. The checks
-- that relate a phase to another column stay, since updates that each change
-- one column can combine into a row neither validated.
CREATE TABLE rollout_campaigns (
    id UUID NOT NULL DEFAULT space_uuid_v7(),
    kind TEXT NOT NULL,
    phase TEXT NOT NULL,
    from_ref TEXT NOT NULL,
    to_ref TEXT NOT NULL,
    parameters JSONB NOT NULL DEFAULT '{}'::jsonb,
    max_in_flight_per_node BIGINT NOT NULL,
    max_in_flight_per_cluster BIGINT NOT NULL,
    failure_budget BIGINT NOT NULL,
    reason TEXT NOT NULL,
    generation BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_by_user_id UUID,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_by_user_id UUID,
    finished_at TIMESTAMPTZ,
    CONSTRAINT rollout_campaigns_pkey PRIMARY KEY (id),
    CONSTRAINT rollout_campaigns_from_ref_check CHECK (
        char_length(from_ref) BETWEEN 1 AND 1024
    ),
    CONSTRAINT rollout_campaigns_to_ref_check CHECK (
        char_length(to_ref) BETWEEN 1 AND 1024
    ),
    CONSTRAINT rollout_campaigns_distinct_refs_check CHECK (
        from_ref <> to_ref
    ),
    CONSTRAINT rollout_campaigns_parameters_check CHECK (
        jsonb_typeof(parameters) = 'object'
    ),
    CONSTRAINT rollout_campaigns_max_in_flight_check CHECK (
        max_in_flight_per_node >= 1
        AND max_in_flight_per_node <= max_in_flight_per_cluster
    ),
    CONSTRAINT rollout_campaigns_failure_budget_check CHECK (
        failure_budget >= 1
    ),
    CONSTRAINT rollout_campaigns_reason_check CHECK (
        char_length(reason) BETWEEN 1 AND 1024
    ),
    CONSTRAINT rollout_campaigns_generation_check CHECK (generation >= 0),
    CONSTRAINT rollout_campaigns_finished_at_check CHECK (
        finished_at IS NULL OR finished_at >= created_at
    ),
    CONSTRAINT rollout_campaigns_finished_at_phase_check CHECK (
        (finished_at IS NOT NULL) = (phase IN ('completed', 'aborted'))
    ),
    CONSTRAINT rollout_campaigns_created_by_user_id_fkey
        FOREIGN KEY (created_by_user_id) REFERENCES users(id) ON DELETE SET NULL,
    CONSTRAINT rollout_campaigns_updated_by_user_id_fkey
        FOREIGN KEY (updated_by_user_id) REFERENCES users(id) ON DELETE SET NULL
);

-- Serves the creator's look for an unfinished campaign of a kind, and of a
-- kind and source.
CREATE INDEX rollout_campaigns_kind_from_ref_idx
    ON rollout_campaigns (kind, from_ref);

CREATE TRIGGER rollout_campaigns_set_updated_at
    BEFORE UPDATE ON rollout_campaigns
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- A campaign's generation, for the admin API's If-Match, raised by the schema
-- rather than the writers, as runtime_upgrade_campaigns_raise_generation does:
-- one more than the old row's whenever any column but generation, updated_at
-- and the two user columns changes (so ON DELETE SET NULL from users doesn't
-- raise it), and the old row's otherwise. A value the writer assigns is
-- overridden. Every other column counts, including ones added later.
CREATE FUNCTION rollout_campaigns_raise_generation() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF (to_jsonb(NEW) - ARRAY['generation', 'updated_at', 'created_by_user_id', 'updated_by_user_id'])
       IS DISTINCT FROM (to_jsonb(OLD) - ARRAY['generation', 'updated_at', 'created_by_user_id', 'updated_by_user_id']) THEN
        NEW.generation := OLD.generation + 1;
    ELSE
        NEW.generation := OLD.generation;
    END IF;

    RETURN NEW;
END;
$$;

CREATE TRIGGER rollout_campaigns_raise_generation
    BEFORE UPDATE ON rollout_campaigns
    FOR EACH ROW EXECUTE FUNCTION rollout_campaigns_raise_generation();

COMMENT ON TABLE rollout_campaigns IS
    'Paced moves of template releases, sandboxes or nodes from one version to another';
COMMENT ON COLUMN rollout_campaigns.kind IS
    'What the campaign moves, such as templates, sandboxes or nodes; its store says which subject kind its items name and how they are paced';
COMMENT ON COLUMN rollout_campaigns.phase IS
    'canary, rolling, paused, completed or aborted; finished_at is set exactly when the phase is completed or aborted';
COMMENT ON COLUMN rollout_campaigns.from_ref IS
    'The version the campaign moves subjects off, in the form its kind defines (an execution environment reference for a runtime upgrade)';
COMMENT ON COLUMN rollout_campaigns.to_ref IS
    'The version the campaign moves subjects to, in the same form as from_ref';
COMMENT ON COLUMN rollout_campaigns.parameters IS
    'Kind-specific settings as a JSON object, such as include_running for a sandbox campaign; the store refuses a key no kind takes';
COMMENT ON COLUMN rollout_campaigns.max_in_flight_per_node IS
    'Items of this campaign in flight at once on any one node, for a kind whose subjects have a node';
COMMENT ON COLUMN rollout_campaigns.max_in_flight_per_cluster IS
    'Items of this campaign in flight at once across the cluster; concurrent campaigns each have their own';
COMMENT ON COLUMN rollout_campaigns.failure_budget IS
    'Failed items at which the campaign pauses itself';
COMMENT ON COLUMN rollout_campaigns.generation IS
    'Raised by one by the rollout_campaigns_raise_generation trigger on every update that changes another column (not updated_at or the user columns); the admin API compares it with If-Match';

-- Subjects aren't foreign keys: subject_kind says which table subject_id
-- names, and an item outlives a subject deleted mid-campaign.
CREATE TABLE rollout_campaign_items (
    campaign_id UUID NOT NULL,
    subject_kind TEXT NOT NULL,
    subject_id UUID NOT NULL,
    phase TEXT NOT NULL,
    attempts BIGINT NOT NULL DEFAULT 0,
    started BOOLEAN NOT NULL DEFAULT FALSE,
    last_error TEXT,
    lease_token UUID,
    lease_expires_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT rollout_campaign_items_pkey PRIMARY KEY (campaign_id, subject_kind, subject_id),
    CONSTRAINT rollout_campaign_items_attempts_check CHECK (attempts >= 0),
    CONSTRAINT rollout_campaign_items_last_error_check CHECK (
        last_error IS NULL OR char_length(last_error) BETWEEN 1 AND 4096
    ),
    CONSTRAINT rollout_campaign_items_lease_pair_check CHECK (
        (lease_token IS NULL) = (lease_expires_at IS NULL)
    ),
    CONSTRAINT rollout_campaign_items_lease_phase_check CHECK (
        (lease_token IS NOT NULL) = (phase = 'in_flight')
    ),
    CONSTRAINT rollout_campaign_items_lease_expires_at_check CHECK (
        lease_expires_at IS NULL OR isfinite(lease_expires_at)
    ),
    CONSTRAINT rollout_campaign_items_campaign_id_fkey
        FOREIGN KEY (campaign_id) REFERENCES rollout_campaigns(id) ON DELETE CASCADE
);

-- Serves per-phase progress counts, picking pending items, and item listings
-- filtered by phase and paginated by subject.
CREATE INDEX rollout_campaign_items_campaign_phase_subject_idx
    ON rollout_campaign_items (campaign_id, phase, subject_id);

-- Serves a canary's look for a pending item that already started before it
-- falls back to untouched ones, walking subject_id in index order.
CREATE INDEX rollout_campaign_items_campaign_phase_started_subject_idx
    ON rollout_campaign_items (campaign_id, phase, started, subject_id);

-- Serves the claim's look for subjects another campaign holds in flight:
-- every campaign's in-flight items of one subject kind.
CREATE INDEX rollout_campaign_items_subject_kind_phase_idx
    ON rollout_campaign_items (subject_kind, phase, subject_id);

CREATE TRIGGER rollout_campaign_items_set_updated_at
    BEFORE UPDATE ON rollout_campaign_items
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

COMMENT ON TABLE rollout_campaign_items IS
    'One template release, sandbox or node in a rollout campaign';
COMMENT ON COLUMN rollout_campaign_items.subject_kind IS
    'template_release, sandbox or node; says which table subject_id names';
COMMENT ON COLUMN rollout_campaign_items.phase IS
    'pending, in_flight, done, failed or skipped';
COMMENT ON COLUMN rollout_campaign_items.started IS
    'TRUE once the item has begun real work, such as recording a partial-move receipt, so a canary can prefer started pending items';
COMMENT ON COLUMN rollout_campaign_items.lease_token IS
    'Set with lease_expires_at exactly while the item is in_flight; the outcome that ends in_flight is recorded only under the matching token';
COMMENT ON COLUMN rollout_campaign_items.lease_expires_at IS
    'An in_flight item past this time may be re-driven under a new token. The token fences only the recorded outcome, so a worker renews its lease while it works and stops once the lease is lost';
