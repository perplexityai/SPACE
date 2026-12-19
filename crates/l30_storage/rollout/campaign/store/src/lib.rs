//! Owning store for generic rollout campaigns in control-plane Postgres: a
//! paced move of many subjects (template releases, sandboxes or nodes) from
//! one version to another.
//!
//! * `rollout_campaigns`: the operator's campaign header.
//! * `rollout_campaign_items`: one subject of a campaign, and its work state.
