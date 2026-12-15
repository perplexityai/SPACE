//! Warm-pool snapshot, `0`-slot fencing, retention clamping, and pool restoration
//! for `space-admin-cli runtime upgrade guards`.

use std::collections::{BTreeMap, BTreeSet};

use pplx_space_template_model::{TemplateName, TemplateTag};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{
    GuardsContext, PolicySyncMode, TagAssignmentRequest, TemplateReleaseRow, api_error,
    assign_release_tag, dedup_uuids, is_guard_tag_entry, render_guard_result,
};
use crate::{
    admin_client::{CliError, WarmPoolConfigOwner, WarmPoolConfigResponse},
    runtime::upgrade::{
        records::{FencedPoolShape, SavedTemplateTag, SavedWarmPoolConfig, SavedWarmPoolPolicy},
        state::UpgradeState,
    },
};

fn has_warm_pool_snapshot(state: &UpgradeState) -> bool {
    state.warm_pool_snapshot_captured
}

fn required_retention_for_guarded(
    releases: &[TemplateReleaseRow],
    template_name: &TemplateName,
    active_guarded_ids: &BTreeSet<Uuid>,
) -> u32 {
    let mut originals: Vec<&TemplateReleaseRow> = releases
        .iter()
        .filter(|r| &r.template_name == template_name && !r.is_spelling_twin(releases))
        .collect();
    originals.sort_by(|a, b| {
        b.created_at
            .cmp(&a.created_at)
            .then_with(|| b.id.cmp(&a.id))
    });
    let max_rank = originals
        .iter()
        .enumerate()
        .filter_map(|(idx, r)| active_guarded_ids.contains(&r.id).then_some(idx + 1))
        .max()
        .unwrap_or(0);
    let guarded_count = active_guarded_ids
        .iter()
        .filter(|id| {
            releases
                .iter()
                .any(|r| r.id == **id && &r.template_name == template_name)
        })
        .count();
    u32::try_from(max_rank.max(guarded_count)).unwrap_or(u32::MAX)
}

fn build_pool_fence_body(release: &TemplateReleaseRow, shape: &FencedPoolShape) -> Value {
    json!({
        "template_release_id": release.id,
        "template_name": release.template_name,
        "vcpu": shape.vcpu,
        "memory_mib": shape.memory_mib,
        "disk_mib": shape.disk_mib,
        "reset_disk_to_template_default": false,
        "target_ready_slots": 0,
        "refill_per_tick": 1,
        "max_warming_slots": 1,
        "namespace": shape.namespace.as_deref().filter(|ns| !ns.is_empty()),
        "enabled": false,
        "encryptable": false,
    })
}

async fn put_json_items(
    ctx: &GuardsContext<'_>,
    path: &str,
    payloads: &[Value],
) -> Result<(), CliError> {
    let url = ctx.client.admin_url(path);
    for payload in payloads {
        if !ctx.dry_run {
            ctx.client
                .send(ctx.client.http.put(&url).json(payload))
                .await?;
        }
    }
    Ok(())
}

pub(super) async fn capture_snapshot(
    ctx: &GuardsContext<'_>,
    json_output: bool,
) -> Result<String, CliError> {
    let lock = ctx.store.lock_for_capture()?;
    let cluster = ctx.store.cluster().clone();
    let mut state = ctx
        .store
        .load_with_lock(lock.as_ref())?
        .unwrap_or_else(|| UpgradeState::new(&cluster));
    let captured_now = !state.warm_pool_snapshot_captured;
    if captured_now {
        if state.saved_warm_pools.is_empty() && state.saved_autoscaler_warm_pools.is_empty() {
            let wire_pools: Vec<WarmPoolConfigResponse> =
                ctx.client.fetch_admin_list("/warm-pools").await?;
            for wire_pool in wire_pools {
                let owner = wire_pool.managed_by;
                let saved = SavedWarmPoolConfig::try_from(wire_pool)?;
                match owner {
                    WarmPoolConfigOwner::Manual => state.saved_warm_pools.push(saved),
                    WarmPoolConfigOwner::Autoscaler if !saved.encryptable && saved.enabled => {
                        state.saved_autoscaler_warm_pools.push(saved);
                    }
                    WarmPoolConfigOwner::Autoscaler => {}
                }
            }
            state.fenced_pool_shapes.clear();
        }
        if state.saved_warm_pool_policies.is_empty() {
            state.saved_warm_pool_policies = ctx.client.fetch_saved_policies().await?;
        }
        if state.saved_template_tags.is_empty() {
            let latest_tag = TemplateTag::latest();
            let mut seen_templates = BTreeSet::new();
            for release in ctx.client.fetch_template_releases().await? {
                if release.is_firecracker()
                    && release.tags.iter().any(|tag| tag == latest_tag.as_str())
                    && seen_templates.insert(release.template_name.clone())
                {
                    state.saved_template_tags.push(SavedTemplateTag {
                        template_name: release.template_name,
                        tag: latest_tag.clone(),
                        release_id: release.id,
                    });
                }
            }
        }
        state.warm_pool_snapshot_captured = true;
        let live_cluster = ctx.client.fetch_cluster_identity().await?;
        if live_cluster.id != cluster.id {
            return Err(live_cluster
                .mismatch(ctx.store.path(), cluster.id, Some(cluster.name))
                .into());
        }
        ctx.store.save(&state, lock.as_ref())?;
    }
    let configs = state.saved_warm_pools.len() + state.saved_autoscaler_warm_pools.len();
    let policies = state.saved_warm_pool_policies.len();
    let tags = state.saved_template_tags.len();
    render_guard_result(
        json_output,
        ctx.dry_run,
        json!({
            "captured_warm_pools": captured_now,
            "warm_pool_configs": configs,
            "warm_pool_policies": policies,
            "saved_template_tags": tags,
        }),
        format!(
            "warm-pool snapshot (captured={captured_now}, configs={configs}, policies={policies}, tags={tags})"
        ),
    )
}

pub(super) async fn sync_warm_pool_policies(
    ctx: &GuardsContext<'_>,
    releases: &[TemplateReleaseRow],
    mode: PolicySyncMode<'_>,
) -> Result<(), CliError> {
    let release_templates: BTreeMap<Uuid, &TemplateName> =
        releases.iter().map(|r| (r.id, &r.template_name)).collect();
    let guard_entries: Vec<SavedTemplateTag> = ctx
        .load_state()?
        .map(|s| {
            s.temporary_template_tags
                .into_iter()
                .filter(is_guard_tag_entry)
                .collect()
        })
        .unwrap_or_default();
    if guard_entries.is_empty() && matches!(mode, PolicySyncMode::RaiseRetentionForProtected { .. })
    {
        return Ok(());
    }
    let mut active_guarded_ids = BTreeSet::new();
    for entry in &guard_entries {
        match mode {
            PolicySyncMode::ClampForDrillCleanup {
                template_name,
                deleting_release_ids,
            } => {
                if !deleting_release_ids.contains(&entry.release_id)
                    && release_templates.get(&entry.release_id) == Some(&template_name)
                {
                    let outcome = assign_release_tag(
                        ctx.client,
                        TagAssignmentRequest {
                            release_id: entry.release_id,
                            tag: &entry.tag,
                            expected_current: None,
                            already_guarded: None,
                        },
                    )
                    .await?;
                    active_guarded_ids.insert(outcome.release_id);
                }
            }
            PolicySyncMode::RaiseRetentionForProtected { newly_tagged } => {
                if release_templates.contains_key(&entry.release_id) {
                    if !ctx.dry_run && !newly_tagged.contains(&entry.release_id) {
                        // Re-touch prior guard tags so every guarded original stays at the top
                        // of the autoscaler's COALESCE(MAX(tag.modified_at), created_at) order.
                        let outcome = assign_release_tag(
                            ctx.client,
                            TagAssignmentRequest {
                                release_id: entry.release_id,
                                tag: &entry.tag,
                                expected_current: None,
                                already_guarded: None,
                            },
                        )
                        .await?;
                        active_guarded_ids.insert(outcome.release_id);
                    } else {
                        active_guarded_ids.insert(entry.release_id);
                    }
                }
            }
        }
    }
    let live_policies = ctx.client.fetch_saved_policies().await?;
    if !ctx.dry_run {
        let clamped_policies: Vec<SavedWarmPoolPolicy> = match mode {
            PolicySyncMode::ClampForDrillCleanup { template_name, .. } => live_policies
                .iter()
                .filter(|p| p.enabled && &p.template_name == template_name)
                .cloned()
                .collect(),
            PolicySyncMode::RaiseRetentionForProtected { .. } => Vec::new(),
        };
        if !live_policies.is_empty() || !clamped_policies.is_empty() {
            let snapshot_policies = live_policies.clone();
            ctx.update_state(|state| {
                for policy in snapshot_policies {
                    let key = (&policy.template_name, policy.vcpu, policy.memory_mib);
                    let exists = state
                        .saved_warm_pool_policies
                        .iter()
                        .any(|saved| (&saved.template_name, saved.vcpu, saved.memory_mib) == key);
                    if !exists {
                        state.saved_warm_pool_policies.push(policy);
                    }
                }
                for clamped in clamped_policies {
                    let key = (&clamped.template_name, clamped.vcpu, clamped.memory_mib);
                    let exists = state
                        .clamped_warm_pool_policies
                        .iter()
                        .any(|saved| (&saved.template_name, saved.vcpu, saved.memory_mib) == key);
                    if !exists {
                        state.clamped_warm_pool_policies.push(clamped);
                    }
                }
            })?;
        }
    }
    let policies_url = ctx.client.admin_url("/warm-pool-policies");
    for mut policy in live_policies.into_iter().filter(|p| p.enabled) {
        let desired_retention = match mode {
            PolicySyncMode::ClampForDrillCleanup { template_name, .. } => {
                if &policy.template_name != template_name {
                    continue;
                }
                let count = u32::try_from(active_guarded_ids.len()).unwrap_or(u32::MAX);
                Some((count > 0).then(|| policy.retain_releases.min(count)))
            }
            PolicySyncMode::RaiseRetentionForProtected { .. } => {
                let needed = required_retention_for_guarded(
                    releases,
                    &policy.template_name,
                    &active_guarded_ids,
                );
                (needed > policy.retain_releases).then_some(Some(needed))
            }
        };
        if let Some(target_retain) = desired_retention
            && !ctx.dry_run
        {
            policy.enabled = target_retain.is_some();
            policy.retain_releases = target_retain.unwrap_or(policy.retain_releases);
            let body = policy.to_upsert_body();
            ctx.client
                .send(ctx.client.http.put(&policies_url).json(&body))
                .await?;
        }
    }
    Ok(())
}

pub(super) async fn fence_releases(
    ctx: &GuardsContext<'_>,
    release_ids: &[Uuid],
    json_output: bool,
) -> Result<String, CliError> {
    let initial_state = ctx.load_state()?;
    if !ctx.dry_run && !initial_state.as_ref().is_some_and(has_warm_pool_snapshot) {
        return Err(CliError::Argument(format!(
            "run `guards snapshot` before `guards fence-release` ({})",
            ctx.store.path().display()
        )));
    }
    let st_ref = initial_state.as_ref();
    let drill_ids: BTreeSet<Uuid> = st_ref
        .into_iter()
        .flat_map(|s| s.drill_release_ids.iter().copied())
        .collect();
    let saved_manuals: BTreeSet<(Uuid, u32, u32)> = st_ref
        .into_iter()
        .flat_map(|s| &s.saved_warm_pools)
        .map(|p| (p.template_release_id, p.vcpu, p.memory_mib))
        .collect();
    let pending_fences: BTreeMap<_, _> = initial_state
        .into_iter()
        .flat_map(|s| s.fenced_pool_shapes)
        .filter(|x| x.pool_id.is_none())
        .map(|x| {
            (
                (x.template_release_id, x.vcpu, x.memory_mib),
                (x.disk_mib, x.namespace),
            )
        })
        .collect();
    let releases = ctx.client.fetch_template_releases().await?;
    let policies = ctx.client.fetch_saved_policies().await?;
    let requested_ids: BTreeSet<Uuid> = release_ids.iter().copied().collect();
    let releases_by_id: BTreeMap<Uuid, &TemplateReleaseRow> =
        releases.iter().map(|r| (r.id, r)).collect();
    let mut disabled_pool_ids = Vec::new();
    let mut fenced_release_ids = Vec::new();

    for release_id in dedup_uuids(release_ids) {
        let Some(release) = releases_by_id.get(&release_id) else {
            continue;
        };
        let mut manual_shapes = BTreeSet::new();
        let mut candidate_shapes: BTreeMap<(u32, u32), (Option<u32>, Option<String>)> =
            BTreeMap::new();
        for pool in &release.warm_pools {
            let k = (release.id, pool.vcpu, pool.memory_mib);
            if pool.managed_by == WarmPoolConfigOwner::Manual
                && !pool.encryptable
                && pending_fences.contains_key(&k)
                && !saved_manuals.contains(&k)
            {
                return Err(CliError::Unsupported(format!(
                    "manual pool {} on release {} {}x{} matches incomplete fence; reconcile explicitly",
                    pool.id, release.id, pool.vcpu, pool.memory_mib
                )));
            }
            if pool.enabled || pool.target_ready_slots > 0 {
                if !ctx.dry_run
                    && let Some(conflict) = ctx.client.retire_pool_idempotent(pool.id).await?
                {
                    return Err(api_error(409, conflict));
                }
                disabled_pool_ids.push(pool.id);
            }
            if pool.managed_by == WarmPoolConfigOwner::Manual {
                manual_shapes.insert((pool.vcpu, pool.memory_mib));
            } else if !pool.encryptable {
                let ns = (!pool.namespace.is_empty()).then(|| pool.namespace.clone());
                candidate_shapes.insert((pool.vcpu, pool.memory_mib), (pool.disk_mib, ns));
            }
        }
        // `PUT /warm-pools` on a spelling original mirrors `enabled: false` and `manual`
        // ownership onto the resolved twin (`pool.rs:146`); skip the manual fence whenever an
        // unfenced sibling shares the digest unless `release` is proven to be a younger twin.
        let has_unfenced_sibling = releases.iter().any(|other| {
            !requested_ids.contains(&other.id)
                && other.template_name == release.template_name
                && other.content_hash == release.content_hash
        });
        if drill_ids.contains(&release_id)
            || (has_unfenced_sibling && !release.is_spelling_twin(&releases))
        {
            continue;
        }
        for policy in &policies {
            if policy.enabled && policy.template_name == release.template_name {
                candidate_shapes
                    .entry((policy.vcpu, policy.memory_mib))
                    .or_insert((policy.disk_mib, None));
            }
        }
        for (&(rid, vcpu, memory_mib), (disk_mib, ns)) in &pending_fences {
            if rid == release.id {
                candidate_shapes
                    .entry((vcpu, memory_mib))
                    .or_insert((*disk_mib, ns.clone()));
            }
        }
        let warm_pools_url = ctx.client.admin_url("/warm-pools");
        for ((vcpu, memory_mib), (disk_mib, namespace)) in candidate_shapes {
            if manual_shapes.contains(&(vcpu, memory_mib)) {
                continue;
            }
            if !ctx.dry_run {
                let shape = FencedPoolShape {
                    template_release_id: release.id,
                    template_name: release.template_name.clone(),
                    vcpu,
                    memory_mib,
                    disk_mib,
                    namespace,
                    pool_id: None,
                };
                let body = build_pool_fence_body(release, &shape);
                let key = (release.id, vcpu, memory_mib);
                let same =
                    |x: &FencedPoolShape| (x.template_release_id, x.vcpu, x.memory_mib) == key;
                ctx.update_state(|st| {
                    if !st.fenced_pool_shapes.iter().any(same) {
                        st.fenced_pool_shapes.push(shape);
                    }
                })?;
                let req = ctx.client.http.put(&warm_pools_url).json(&body);
                let raw = ctx.client.send(req).await?;
                let pid_f = |v: Value| v.get("id")?.as_str()?.parse().ok();
                if let Some(pid) = serde_json::from_str(&raw).ok().and_then(pid_f) {
                    ctx.update_state(|st| {
                        for x in st.fenced_pool_shapes.iter_mut().filter(|x| same(x)) {
                            x.pool_id = Some(pid);
                        }
                    })?;
                }
            }
            if !fenced_release_ids.contains(&release.id) {
                fenced_release_ids.push(release.id);
            }
        }
    }
    let summary = format!(
        "fenced releases (retired_pools={}, fenced_releases={})",
        disabled_pool_ids.len(),
        fenced_release_ids.len()
    );
    render_guard_result(
        json_output,
        ctx.dry_run,
        json!({
            "disabled_pool_ids": disabled_pool_ids,
            "fenced_release_ids": fenced_release_ids,
        }),
        summary,
    )
}

fn pool_restore_sort_key(
    config: &SavedWarmPoolConfig,
    state: &UpgradeState,
    releases: &[TemplateReleaseRow],
    releases_by_id: &BTreeMap<Uuid, &TemplateReleaseRow>,
) -> (u8, u8, u8, u8, Option<jiff::Timestamp>, Uuid, u32, u32) {
    let id = config.template_release_id;
    let known_twin =
        u8::from(state.rebuilt_release_ids.contains(&id) || state.drill_release_ids.contains(&id));
    let Some(rel) = releases_by_id.get(&id) else {
        return (
            1,
            1,
            known_twin,
            1,
            None,
            id,
            config.vcpu,
            config.memory_mib,
        );
    };
    let is_digest_twin = rel.created_at.is_some_and(|created_at| {
        releases.iter().any(|other| {
            other.id != rel.id
                && other.template_name == rel.template_name
                && other.content_hash == rel.content_hash
                && other
                    .created_at
                    .is_some_and(|other_ts| (other_ts, other.id) < (created_at, rel.id))
        })
    });
    (
        0,
        u8::from(is_digest_twin),
        known_twin,
        u8::from(rel.created_at.is_none()),
        rel.created_at,
        id,
        config.vcpu,
        config.memory_mib,
    )
}

pub(super) async fn restore_warm_pools(
    ctx: &GuardsContext<'_>,
    json_output: bool,
) -> Result<String, CliError> {
    let state_path = ctx.store.path().display();
    let state = ctx
        .load_state()?
        .ok_or_else(|| CliError::Argument(format!("no state file at {state_path}")))?;
    if !has_warm_pool_snapshot(&state) {
        return Err(CliError::Argument(format!(
            "no warm-pool snapshot in {state_path}"
        )));
    }
    let mut policy_bodies: Vec<Value> = state
        .saved_warm_pool_policies
        .iter()
        .map(SavedWarmPoolPolicy::to_upsert_body)
        .collect();
    let saved_policy_keys: BTreeSet<(&TemplateName, u32, u32)> = state
        .saved_warm_pool_policies
        .iter()
        .map(|p| (&p.template_name, p.vcpu, p.memory_mib))
        .collect();
    for clamped in &state.clamped_warm_pool_policies {
        if !saved_policy_keys.contains(&(&clamped.template_name, clamped.vcpu, clamped.memory_mib))
        {
            policy_bodies.push(clamped.to_upsert_body());
        }
    }
    put_json_items(ctx, "/warm-pool-policies", &policy_bodies).await?;
    if !ctx.dry_run && !state.clamped_warm_pool_policies.is_empty() {
        ctx.update_state(|updated| updated.clamped_warm_pool_policies.clear())?;
    }

    let mut seen_shapes = BTreeSet::new();
    let mut pools_to_restore: Vec<SavedWarmPoolConfig> = Vec::new();
    for manual in &state.saved_warm_pools {
        seen_shapes.insert((manual.template_release_id, manual.vcpu, manual.memory_mib));
        pools_to_restore.push(manual.clone());
    }
    let prior_tagged_ids: BTreeSet<Uuid> = state
        .saved_template_tags
        .iter()
        .map(|e| e.release_id)
        .collect();

    for fenced in &state.fenced_pool_shapes {
        let shape_key = (fenced.template_release_id, fenced.vcpu, fenced.memory_mib);
        if !seen_shapes.insert(shape_key) {
            continue;
        }
        if let Some(autoscaler_pool) = state
            .saved_autoscaler_warm_pools
            .iter()
            .find(|p| !p.encryptable && (p.template_release_id, p.vcpu, p.memory_mib) == shape_key)
        {
            if autoscaler_pool.enabled {
                pools_to_restore.push(autoscaler_pool.clone());
            }
            continue;
        }
        let is_pre_upgrade = prior_tagged_ids.contains(&fenced.template_release_id)
            || (!state
                .rebuilt_release_ids
                .contains(&fenced.template_release_id)
                && !state
                    .drill_release_ids
                    .contains(&fenced.template_release_id));
        if is_pre_upgrade
            && let Some(policy) = state.saved_warm_pool_policies.iter().find(|p| {
                p.enabled
                    && p.min_ready_slots > 0
                    && p.template_name == fenced.template_name
                    && (p.vcpu, p.memory_mib) == (fenced.vcpu, fenced.memory_mib)
            })
        {
            pools_to_restore.push(SavedWarmPoolConfig {
                id: Uuid::nil(),
                template_release_id: fenced.template_release_id,
                template_name: fenced.template_name.clone(),
                content_hash: String::new(),
                vcpu: fenced.vcpu,
                memory_mib: fenced.memory_mib,
                disk_mib: fenced.disk_mib.or(policy.disk_mib),
                target_ready_slots: policy.min_ready_slots,
                refill_per_tick: policy.refill_per_tick,
                max_warming_slots: policy.max_warming_slots,
                namespace: fenced.namespace.clone(),
                enabled: true,
                encryptable: false,
            });
        }
    }

    if !ctx.dry_run && pools_to_restore.len() > 1 {
        // `PUT /warm-pools` on a digest original cascades to its resolved twin (`pool.rs:154`),
        // whereas a twin's own `PUT` updates only that twin; restore originals before twins.
        let releases = ctx.client.fetch_template_releases().await?;
        let by_id: BTreeMap<Uuid, &TemplateReleaseRow> =
            releases.iter().map(|r| (r.id, r)).collect();
        pools_to_restore.sort_by_key(|cfg| pool_restore_sort_key(cfg, &state, &releases, &by_id));
    }
    let manual_pool_bodies: Vec<Value> = pools_to_restore
        .iter()
        .map(SavedWarmPoolConfig::to_upsert_body)
        .collect();
    put_json_items(ctx, "/warm-pools", &manual_pool_bodies).await?;
    let (policies_n, pools_n) = (policy_bodies.len(), manual_pool_bodies.len());
    render_guard_result(
        json_output,
        ctx.dry_run,
        json!({ "restored_policies": policies_n, "restored_manual_pools": pools_n }),
        format!("restored warm pools (policies={policies_n}, manual_pools={pools_n})"),
    )
}

pub(super) async fn restore_clamped_policies(ctx: &GuardsContext<'_>) -> Result<(), CliError> {
    if ctx.dry_run {
        return Ok(());
    }
    let Some(state) = ctx.load_state()? else {
        return Ok(());
    };
    if state.clamped_warm_pool_policies.is_empty() {
        return Ok(());
    }
    let mut restored_keys = BTreeSet::new();
    let mut first_error: Option<CliError> = None;
    let url = ctx.client.admin_url("/warm-pool-policies");
    for policy in &state.clamped_warm_pool_policies {
        let body = policy.to_upsert_body();
        match ctx.client.send(ctx.client.http.put(&url).json(&body)).await {
            Ok(_) => {
                restored_keys.insert((
                    policy.template_name.clone(),
                    policy.vcpu,
                    policy.memory_mib,
                ));
            }
            Err(err) => {
                if first_error.is_none() {
                    first_error = Some(err);
                }
            }
        }
    }
    if !restored_keys.is_empty() {
        ctx.update_state(|updated| {
            updated.clamped_warm_pool_policies.retain(|p| {
                !restored_keys.contains(&(p.template_name.clone(), p.vcpu, p.memory_mib))
            });
        })?;
    }
    first_error.map_or(Ok(()), Err)
}
