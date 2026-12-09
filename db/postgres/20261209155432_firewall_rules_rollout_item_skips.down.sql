-- Roll back the images that read and write these columns, then run this.
-- It drops the record of which targets past rollouts skipped and why; list
-- them first (`space-admin firewall items <rollout> --phase pending`) if they
-- may still need re-rolling.
SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

ALTER TABLE firewall_rules_rollout_items
    DROP CONSTRAINT firewall_rules_rollout_items_offline_since_check,
    DROP CONSTRAINT firewall_rules_rollout_items_skip_pair_check,
    DROP CONSTRAINT firewall_rules_rollout_items_skip_reason_check,
    -- squawk-ignore ban-drop-column
    DROP COLUMN offline_since,
    -- squawk-ignore ban-drop-column
    DROP COLUMN skipped_at,
    -- squawk-ignore ban-drop-column
    DROP COLUMN skip_reason;
